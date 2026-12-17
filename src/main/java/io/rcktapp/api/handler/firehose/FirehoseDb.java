package io.rcktapp.api.handler.firehose;

import org.atteo.evo.inflector.English;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.firehose.FirehoseAsyncClient;
import software.amazon.awssdk.services.firehose.model.Record;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import io.forty11.j.J;
import io.rcktapp.api.Collection;
import io.rcktapp.api.Db;
import io.rcktapp.api.Entity;
import io.rcktapp.api.Table;

/**
 * Maps collections to Kinesis Firehose streams, and owns what FirehosePostHandler needs beyond
 * the Firehose client: the retry thread and the optional dead-letter queue.
 * <p>
 * shutdown() closes the clients. Service.addApi()/removeApi() call it when a config reload
 * replaces an Api, so a request still running on the old Api at that moment can find the client
 * closed. Outstanding calls are waited for first (up to retryShutdownWaitMs) to keep that window
 * small. Deployments that reload config at runtime (snooze.configTimeout &gt; 0) should know this;
 * liftck_snooze sets snooze.configTimeout=0.
 */
public class FirehoseDb extends Db
{
   protected String awsAccessKey = null;
   protected String awsSecretKey = null;
   protected String awsRegion    = null;

   /**
    * A CSV of pipe delimited collection name to table name pairs.
    *
    * Example: firehosedb.includeStreams=impression|liftck-player9-impression
    *
    * Or if the collection name is the name as the table name you can just send a the name
    *
    * Example: firehosedb.includeStreams=liftck-player9-impression
    */
   protected String includeStreams;

   /**
    * Optional SQS queue URL. Records that can't be delivered (retries exhausted, failed call,
    * shutdown) are sent there, one message per Firehose record. The body is the record's
    * newline-delimited JSON, so it can be put back on the stream as is; the message attributes
    * <code>stream</code> and <code>reason</code> say where it was going and why it failed.
    * Without a URL, lost records are only logged.
    */
   protected String deadLetterQueueUrl = null;

   /** How long each shutdown() wait lasts: for due retries, outstanding calls and dead-letter sends. */
   protected long   retryShutdownWaitMs = 2000;

   /**
    * Largest message body sent to the dead-letter queue, and the most sent in one batch call. A record
    * larger than this is split at line boundaries into several messages, so no event is cut. Keep it a
    * little under the queue's MaximumMessageSize to leave room for attributes. The default, 250,000,
    * is safe for a 256 KiB queue; a queue that allows 1 MiB messages can raise it up to 1,040,000.
    */
   protected int    deadLetterMaxMessageBytes = 250_000;

   /**
    * SendMessageBatch can answer 200 with some entries failed, and the AWS SDK only retries when the
    * whole call fails. Entries that failed for a reason on SQS's side (not the sender's) are sent
    * again up to deadLetterMaxRetries times, after a random delay of up to
    * deadLetterRetryBaseDelayMs &times; 2<sup>attempt</sup> (capped at deadLetterMaxRetryDelayMs).
    */
   protected int    deadLetterMaxRetries         = 3;
   protected long   deadLetterRetryBaseDelayMs   = 200;
   protected long   deadLetterMaxRetryDelayMs    = 5000;

   /** SQS SendMessageBatch limits: 10 messages, 1 MiB in total; leave room for the attributes. */
   static final int SQS_BATCH_MAX_ENTRIES = 10;
   static final int SQS_BATCH_MAX_BYTES   = 1_040_000;

   // runtime state is transient so the config loader skips it
   transient FirehoseAsyncClient firehoseClient = null;
   transient SqsAsyncClient      sqsClient      = null;

   private transient ScheduledExecutorService          retryScheduler = null;
   private transient volatile boolean                  shuttingDown   = false;
   private transient volatile boolean                  sqsClosed      = false;
   private final transient Set<PendingRetry>           pendingRetries = ConcurrentHashMap.newKeySet();
   private final transient Set<CompletableFuture<?>>   inFlight       = ConcurrentHashMap.newKeySet();

   private static final class PendingRetry
   {
      final String       streamName;
      final List<Record> records;
      final Byte         eventSeparator;

      PendingRetry(String streamName, List<Record> records, Byte eventSeparator)
      {
         this.streamName = streamName;
         this.records = records;
         this.eventSeparator = eventSeparator;
      }
   }

   @Override
   public void bootstrapApi() throws Exception
   {
      FirehoseAsyncClient firehoseClient = getFirehoseClient();

      this.setType("firehose");

      if (!J.empty(includeStreams))
      {
         String[] parts = includeStreams.split(",");
         for (String part : parts)
         {
            String[] arr = part.split("\\|");
            String collectionName = arr[0];
            String streamName = collectionName;
            if (arr.length > 1)
            {
               streamName = arr[1];
            }

            Table table = new Table(this, streamName);
            addTable(table);

            Collection collection = new Collection();
            if (!collectionName.endsWith("s"))
               collectionName = English.plural(collectionName);

            collection.setName(collectionName);

            Entity entity = new Entity();
            entity.setTbl(table);
            entity.setHint(table.getName());
            entity.setCollection(collection);

            collection.setEntity(entity);

            api.addCollection(collection);
         }
      }
      else
      {
         log.warn("FirehoseDb must have 'includeStreams' configured to be used");
      }
   }

   public FirehoseAsyncClient getFirehoseClient()
   {
      if (this.firehoseClient == null)
      {
         synchronized (this)
         {
            if (this.firehoseClient == null)
            {
               firehoseClient = buildClient(FirehoseAsyncClient.builder());
            }
         }
      }

      return firehoseClient;
   }

   /** The dead-letter SQS client, or null when no deadLetterQueueUrl is configured. */
   public SqsAsyncClient getSqsClient()
   {
      if (J.empty(deadLetterQueueUrl) || sqsClosed)
         return null;

      if (this.sqsClient == null)
      {
         synchronized (this)
         {
            if (this.sqsClient == null && !sqsClosed)
            {
               sqsClient = buildClient(SqsAsyncClient.builder());
            }
         }
      }
      return sqsClient;
   }

   private <B extends AwsClientBuilder<B, C>, C> C buildClient(B builder)
   {
      if (!J.empty(awsRegion))
         builder.region(Region.of(awsRegion));

      if (!J.empty(awsAccessKey) && !J.empty(awsSecretKey))
      {
         AwsBasicCredentials creds = AwsBasicCredentials.create(awsAccessKey, awsSecretKey);
         builder.credentialsProvider(StaticCredentialsProvider.create(creds));
      }

      return builder.build();
   }

   /**
    * Runs a retry after delayMs on this Db's retry thread. Returns false when the Db is shutting
    * down; the caller should then treat the records as lost. eventSeparator is used if shutdown
    * dead-letters the retry.
    */
   public boolean scheduleRetry(String streamName, List<Record> records, Runnable retry, long delayMs, Byte eventSeparator)
   {
      if (shuttingDown)
         return false;

      PendingRetry pending = new PendingRetry(streamName, records, eventSeparator);
      pendingRetries.add(pending);
      try
      {
         getRetryScheduler().schedule(() -> {
            if (pendingRetries.remove(pending)) // shutdown may already have dead-lettered it
               retry.run();
         }, delayMs, TimeUnit.MILLISECONDS);
         return true;
      }
      catch (RejectedExecutionException e)
      {
         // whoever removes the pending retry first owns its records: if shutdown got it, they are handled
         return !pendingRetries.remove(pending);
      }
   }

   /** Tracks an outstanding call so shutdown() can wait for it. Returns the same future. */
   public <T> CompletableFuture<T> track(CompletableFuture<T> future)
   {
      inFlight.add(future);
      future.whenComplete((result, error) -> inFlight.remove(future));
      return future;
   }

   private synchronized ScheduledExecutorService getRetryScheduler()
   {
      if (shuttingDown)
         throw new RejectedExecutionException("FirehoseDb is shutting down");

      if (retryScheduler == null)
      {
         retryScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "firehose-retry");
            t.setDaemon(true);
            return t;
         });
      }
      return retryScheduler;
   }

   /**
    * Records that won't reach Firehose: sends them to the dead-letter queue in batches of up to
    * 10 messages, splitting any record over deadLetterMaxMessageBytes after an eventSeparator. Logs
    * them as lost when there is no queue or a send fails. Never throws.
    * <p>
    * Pass a null eventSeparator when events aren't one per separator-terminated line (e.g.
    * pretty-printed JSON): records are then never split, and counts are records.
    */
   public CompletableFuture<Void> deadLetter(String streamName, List<Record> records, String reason, String detail, Byte eventSeparator)
   {
      try
      {
         return sendToDeadLetterQueue(streamName, records, reason, detail, eventSeparator);
      }
      catch (Exception e)
      {
         log.error("Firehose: {} records lost for '{}' ({}): dead-letter failed: {}. {}", records.size(), streamName, reason, e.toString(), detail);
         return CompletableFuture.completedFuture(null);
      }
   }

   private CompletableFuture<Void> sendToDeadLetterQueue(String streamName, List<Record> records, String reason, String detail, Byte eventSeparator)
   {
      // with aggregation one record holds many events, so report events (and bytes), not just records
      int events = 0;
      long bytesTotal = 0;
      for (Record record : records)
      {
         byte[] bytes = record.data().asByteArrayUnsafe();
         events += eventCount(bytes, eventSeparator);
         bytesTotal += bytes.length;
      }

      SqsAsyncClient sqs = getSqsClient();
      if (sqs == null)
      {
         log.error("Firehose: {} events ({} records, {} bytes) lost for '{}' ({}): {}", events, records.size(), bytesTotal, streamName, reason, detail);
         return CompletableFuture.completedFuture(null);
      }

      List<byte[]> bodies = new ArrayList<>();
      for (Record record : records)
      {
         byte[] bytes = record.data().asByteArrayUnsafe();
         if (bytes.length <= deadLetterMaxMessageBytes)
            bodies.add(bytes);
         else if (eventSeparator != null)
            bodies.addAll(splitAtLines(bytes, streamName, reason, eventSeparator));
         else
            log.error("Firehose: 1 records ({} bytes) lost for '{}' ({}): larger than the dead-letter message limit and its events can't be split safely", bytes.length, streamName, reason);
      }

      log.warn("Firehose: sending {} events ({} records, {} bytes) for '{}' to the dead-letter queue as {} messages ({}): {}", events, records.size(), bytesTotal, streamName, bodies.size(), reason, detail);

      List<CompletableFuture<?>> sends = new ArrayList<>();
      List<SendMessageBatchRequestEntry> entries = new ArrayList<>();
      long entriesBytes = 0;
      for (byte[] body : bodies)
      {
         if (!entries.isEmpty() && (entries.size() >= SQS_BATCH_MAX_ENTRIES || entriesBytes + body.length > Math.min(SQS_BATCH_MAX_BYTES, deadLetterMaxMessageBytes)))
         {
            sends.add(sendBatch(sqs, streamName, reason, entries, eventSeparator));
            entries = new ArrayList<>();
            entriesBytes = 0;
         }
         entries.add(SendMessageBatchRequestEntry.builder()//
               .id(Integer.toString(entries.size()))//
               .messageBody(new String(body, StandardCharsets.UTF_8))//
               .messageAttributes(Map.of("stream", attribute(streamName), "reason", attribute(reason)))//
               .build());
         entriesBytes += body.length;
      }
      if (!entries.isEmpty())
         sends.add(sendBatch(sqs, streamName, reason, entries, eventSeparator));

      return CompletableFuture.allOf(sends.toArray(new CompletableFuture[0])).handle((ok, error) -> null);
   }

   private CompletableFuture<?> sendBatch(SqsAsyncClient sqs, String streamName, String reason, List<SendMessageBatchRequestEntry> entries, Byte eventSeparator)
   {
      // one tracked future covers the first call and every resend, so shutdown() waits for all of them
      return track(sendBatch(sqs, streamName, reason, entries, eventSeparator, 0));
   }

   private CompletableFuture<Void> sendBatch(SqsAsyncClient sqs, String streamName, String reason, List<SendMessageBatchRequestEntry> entries, Byte eventSeparator, int attempt)
   {
      CompletableFuture<SendMessageBatchResponse> call;
      try
      {
         call = sqs.sendMessageBatch(SendMessageBatchRequest.builder().queueUrl(deadLetterQueueUrl).entries(entries).build());
      }
      catch (Exception e)
      {
         log.error("Firehose: {} events ({} messages) lost for '{}' ({}): dead-letter send failed: {}", eventCount(entries, eventSeparator), entries.size(), streamName, reason, e.toString());
         return CompletableFuture.completedFuture(null);
      }

      return call.handle((response, error) -> {
         if (error != null)
         {
            // the whole call failed: the AWS SDK has already retried it
            log.error("Firehose: {} events ({} messages) lost for '{}' ({}): dead-letter send failed: {}", eventCount(entries, eventSeparator), entries.size(), streamName, reason, error.toString());
            return CompletableFuture.<Void> completedFuture(null);
         }

         List<SendMessageBatchRequestEntry> again = new ArrayList<>();
         for (BatchResultErrorEntry failed : response.failed())
         {
            List<SendMessageBatchRequestEntry> failedEntries = new ArrayList<>();
            for (SendMessageBatchRequestEntry entry : entries)
               if (entry.id().equals(failed.id()))
                  failedEntries.add(entry);

            // a sender fault (bad request) can't succeed on a resend
            if (Boolean.TRUE.equals(failed.senderFault()) || attempt >= deadLetterMaxRetries)
               log.error("Firehose: {} events (1 messages) lost for '{}' ({}): dead-letter send failed: {} {}", eventCount(failedEntries, eventSeparator), streamName, reason, failed.code(), failed.message());
            else
               again.addAll(failedEntries);
         }

         if (again.isEmpty())
            return CompletableFuture.<Void> completedFuture(null);

         // no retry scheduler here: it is already stopped when shutdown dead-letters its pending retries,
         // and a delayed executor needs no shutdown. While shutting down, resend at once instead of waiting.
         long delay = shuttingDown ? 0 : deadLetterRetryDelayMs(attempt);
         log.warn("Firehose: resending {} dead-letter messages for '{}' ({}) in {} ms (attempt {})", again.size(), streamName, reason, delay, attempt + 1);
         return CompletableFuture.supplyAsync(() -> (Void) null, CompletableFuture.delayedExecutor(delay, TimeUnit.MILLISECONDS))//
               .thenCompose(ignored -> sendBatch(sqs, streamName, reason, again, eventSeparator, attempt + 1));
      }).thenCompose(next -> next);
   }

   /** Full jitter: a random delay between 0 and min(deadLetterMaxRetryDelayMs, deadLetterRetryBaseDelayMs * 2^attempt). */
   long deadLetterRetryDelayMs(int attempt)
   {
      // clamp bad settings instead of throwing: negative values become 0, and shifts can't overflow
      long cap = Math.min(Math.max(deadLetterMaxRetryDelayMs, 0), Long.MAX_VALUE - 1);
      long base = Math.max(deadLetterRetryBaseDelayMs, 0);
      int shift = Math.min(Math.max(attempt, 0), 20);
      long ceiling = base > (cap >> shift) ? cap : Math.min(cap, base << shift);
      return ThreadLocalRandom.current().nextLong(ceiling + 1);
   }

   /** Splits bytes into chunks of whole events (each ending in eventSeparator), each at most deadLetterMaxMessageBytes. */
   List<byte[]> splitAtLines(byte[] bytes, String streamName, String reason, byte eventSeparator)
   {
      List<byte[]> chunks = new ArrayList<>();
      int chunkStart = 0;
      int lineStart = 0;
      for (int i = 0; i < bytes.length; i++)
      {
         if (bytes[i] != eventSeparator && i != bytes.length - 1)
            continue;

         int lineEnd = i + 1; // exclusive, includes the newline
         if (lineEnd - lineStart > deadLetterMaxMessageBytes)
         {
            if (lineStart > chunkStart)
               chunks.add(java.util.Arrays.copyOfRange(bytes, chunkStart, lineStart));
            log.error("Firehose: 1 events ({} bytes) lost for '{}' ({}): the event is larger than the dead-letter message limit", lineEnd - lineStart, streamName, reason);
            chunkStart = lineEnd;
         }
         else if (lineEnd - chunkStart > deadLetterMaxMessageBytes)
         {
            chunks.add(java.util.Arrays.copyOfRange(bytes, chunkStart, lineStart));
            chunkStart = lineStart;
         }
         lineStart = lineEnd;
      }
      if (chunkStart < bytes.length)
         chunks.add(java.util.Arrays.copyOfRange(bytes, chunkStart, bytes.length));
      return chunks;
   }

   /** Events in bytes separated by eventSeparator; with no known separator, the bytes count as one record. */
   static int eventCount(byte[] bytes, Byte eventSeparator)
   {
      if (eventSeparator == null)
         return bytes.length > 0 ? 1 : 0;
      int count = 0;
      for (byte b : bytes)
         if (b == eventSeparator)
            count++;
      if (bytes.length > 0 && bytes[bytes.length - 1] != eventSeparator)
         count++;
      return count;
   }

   private static int eventCount(List<SendMessageBatchRequestEntry> entries, Byte eventSeparator)
   {
      int count = 0;
      for (SendMessageBatchRequestEntry entry : entries)
         count += eventCount(entry.messageBody().getBytes(StandardCharsets.UTF_8), eventSeparator);
      return count;
   }

   private static MessageAttributeValue attribute(String value)
   {
      return MessageAttributeValue.builder().dataType("String").stringValue(value).build();
   }

   /**
    * Stops retries and closes the clients, in an order that doesn't lose records:
    * retries due within retryShutdownWaitMs still run; outstanding Firehose calls are waited for;
    * retries that never ran go to the dead-letter queue; Firehose is closed (calls it cuts off are
    * dead-lettered while SQS is still open); dead-letter sends are waited for; then SQS is closed.
    */
   @Override
   public void shutdown()
   {
      // An interrupt must not cut the later waits short (SQS would close under sends still running),
      // so remember it, finish the waits (each is bounded by retryShutdownWaitMs) and restore it at the end.
      boolean interrupted = false;
      try
      {
         interrupted = shutdownClients();
      }
      finally
      {
         if (interrupted)
            Thread.currentThread().interrupt();
      }
   }

   /** Does the work of shutdown(); returns true if the thread was interrupted along the way. */
   private boolean shutdownClients()
   {
      boolean interrupted = false;
      ScheduledExecutorService scheduler;
      synchronized (this)
      {
         shuttingDown = true;
         scheduler = retryScheduler;
      }

      if (scheduler != null)
      {
         scheduler.shutdown();
         try
         {
            if (!scheduler.awaitTermination(retryShutdownWaitMs, TimeUnit.MILLISECONDS))
               scheduler.shutdownNow();
         }
         catch (InterruptedException e)
         {
            scheduler.shutdownNow();
            interrupted = true;
         }
      }

      interrupted |= awaitInFlight();

      for (PendingRetry pending : new ArrayList<>(pendingRetries))
      {
         if (pendingRetries.remove(pending))
            deadLetter(pending.streamName, pending.records, "shutdown", "retry not sent before shutdown", pending.eventSeparator);
      }

      closeQuietly(firehoseClient);
      interrupted |= awaitInFlight();

      synchronized (this)
      {
         sqsClosed = true;
      }
      closeQuietly(sqsClient);
      return interrupted;
   }

   /** Waits (at most retryShutdownWaitMs) for outstanding calls; returns true if the thread was interrupted meanwhile. */
   private boolean awaitInFlight()
   {
      boolean interrupted = false;
      long deadline = System.currentTimeMillis() + retryShutdownWaitMs;
      while (!inFlight.isEmpty())
      {
         long left = deadline - System.currentTimeMillis();
         if (left <= 0)
         {
            log.warn("Firehose: {} calls still outstanding at shutdown", inFlight.size());
            break;
         }
         try
         {
            CompletableFuture.allOf(inFlight.toArray(new CompletableFuture[0])).get(left, TimeUnit.MILLISECONDS);
         }
         catch (InterruptedException e)
         {
            // get() cleared the flag; remember it and keep waiting until the deadline
            interrupted = true;
         }
         catch (Exception e)
         {
            // a failed call is still finished; loop to pick up anything started meanwhile
         }
      }
      return interrupted;
   }

   private void closeQuietly(AutoCloseable client)
   {
      if (client == null)
         return;
      try
      {
         client.close();
      }
      catch (Exception e)
      {
         log.warn("Firehose: error closing {}: {}", client.getClass().getSimpleName(), e.toString());
      }
   }

}
