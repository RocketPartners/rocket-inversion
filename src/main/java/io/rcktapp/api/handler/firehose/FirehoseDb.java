package io.rcktapp.api.handler.firehose;

import org.atteo.evo.inflector.English;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.firehose.FirehoseAsyncClient;
import software.amazon.awssdk.services.firehose.FirehoseAsyncClientBuilder;
import software.amazon.awssdk.services.firehose.model.Record;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.SqsAsyncClientBuilder;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;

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
    * little under the queue's MaximumMessageSize to leave room for attributes, e.g. 250000 for a
    * 256 KiB queue (the default, 1,040,000, suits a 1 MiB queue).
    */
   protected int    deadLetterMaxMessageBytes = 1_040_000;

   /** SQS SendMessageBatch limits: 10 messages, 1 MiB in total; leave room for the attributes. */
   static final int SQS_BATCH_MAX_ENTRIES = 10;
   static final int SQS_BATCH_MAX_BYTES   = 1_040_000;

   FirehoseAsyncClient firehoseClient = null;
   SqsAsyncClient      sqsClient      = null;

   private ScheduledExecutorService             retryScheduler = null;
   private volatile boolean                     shuttingDown   = false;
   private volatile boolean                     sqsClosed      = false;
   private final Set<PendingRetry>              pendingRetries = ConcurrentHashMap.newKeySet();
   // raw element type on purpose: Configurator.ApiIncluder casts each Db collection field's element type to Class
   @SuppressWarnings("rawtypes")
   private final Set<CompletableFuture>         inFlight       = ConcurrentHashMap.newKeySet();

   private static final class PendingRetry
   {
      final String       streamName;
      final List<Record> records;

      PendingRetry(String streamName, List<Record> records)
      {
         this.streamName = streamName;
         this.records = records;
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
               FirehoseAsyncClientBuilder builder = FirehoseAsyncClient.builder();
               if (!J.empty(awsRegion))
                  builder.region(Region.of(awsRegion));

               if (!J.empty(awsAccessKey) && !J.empty(awsSecretKey))
               {
                  AwsBasicCredentials creds = AwsBasicCredentials.create(awsAccessKey, awsSecretKey);
                  builder.credentialsProvider(StaticCredentialsProvider.create(creds));
               }

               firehoseClient = builder.build();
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
               SqsAsyncClientBuilder builder = SqsAsyncClient.builder();
               if (!J.empty(awsRegion))
                  builder.region(Region.of(awsRegion));

               if (!J.empty(awsAccessKey) && !J.empty(awsSecretKey))
               {
                  AwsBasicCredentials creds = AwsBasicCredentials.create(awsAccessKey, awsSecretKey);
                  builder.credentialsProvider(StaticCredentialsProvider.create(creds));
               }

               sqsClient = builder.build();
            }
         }
      }
      return sqsClient;
   }

   /**
    * Runs a retry after delayMs on this Db's retry thread. Returns false when the Db is shutting
    * down; the caller should then treat the records as lost.
    */
   public boolean scheduleRetry(String streamName, List<Record> records, Runnable retry, long delayMs)
   {
      if (shuttingDown)
         return false;

      PendingRetry pending = new PendingRetry(streamName, records);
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
    * 10 messages, splitting any record over deadLetterMaxMessageBytes at line boundaries. Logs
    * them as lost when there is no queue or a send fails. Never throws.
    */
   public CompletableFuture<Void> deadLetter(String streamName, List<Record> records, String reason, String detail)
   {
      SqsAsyncClient sqs = getSqsClient();
      if (sqs == null)
      {
         log.error("Firehose: {} records lost for '{}' ({}): {}", records.size(), streamName, reason, detail);
         return CompletableFuture.completedFuture(null);
      }

      List<byte[]> bodies = new ArrayList<>();
      for (Record record : records)
      {
         byte[] bytes = record.data().asByteArrayUnsafe();
         if (bytes.length <= deadLetterMaxMessageBytes)
            bodies.add(bytes);
         else
            bodies.addAll(splitAtLines(bytes, streamName, reason));
      }

      log.warn("Firehose: sending {} records for '{}' to the dead-letter queue as {} messages ({}): {}", records.size(), streamName, bodies.size(), reason, detail);

      List<CompletableFuture<?>> sends = new ArrayList<>();
      List<SendMessageBatchRequestEntry> entries = new ArrayList<>();
      long entriesBytes = 0;
      for (byte[] body : bodies)
      {
         if (!entries.isEmpty() && (entries.size() >= SQS_BATCH_MAX_ENTRIES || entriesBytes + body.length > Math.min(SQS_BATCH_MAX_BYTES, deadLetterMaxMessageBytes)))
         {
            sends.add(sendBatch(sqs, streamName, reason, entries));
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
         sends.add(sendBatch(sqs, streamName, reason, entries));

      return CompletableFuture.allOf(sends.toArray(new CompletableFuture[0])).handle((ok, error) -> null);
   }

   private CompletableFuture<?> sendBatch(SqsAsyncClient sqs, String streamName, String reason, List<SendMessageBatchRequestEntry> entries)
   {
      SendMessageBatchRequest request = SendMessageBatchRequest.builder().queueUrl(deadLetterQueueUrl).entries(entries).build();
      try
      {
         return track(sqs.sendMessageBatch(request).whenComplete((response, error) -> {
            if (error != null)
            {
               log.error("Firehose: {} messages lost for '{}' ({}): dead-letter send failed: {}", entries.size(), streamName, reason, error.toString());
               return;
            }
            for (BatchResultErrorEntry failed : response.failed())
               log.error("Firehose: 1 messages lost for '{}' ({}): dead-letter send failed: {} {}", streamName, reason, failed.code(), failed.message());
         }));
      }
      catch (Exception e)
      {
         log.error("Firehose: {} messages lost for '{}' ({}): dead-letter send failed: {}", entries.size(), streamName, reason, e.toString());
         return CompletableFuture.completedFuture(null);
      }
   }

   /** Splits newline-delimited bytes into chunks of whole lines, each at most deadLetterMaxMessageBytes. */
   List<byte[]> splitAtLines(byte[] bytes, String streamName, String reason)
   {
      List<byte[]> chunks = new ArrayList<>();
      int chunkStart = 0;
      int lineStart = 0;
      for (int i = 0; i < bytes.length; i++)
      {
         if (bytes[i] != '\n' && i != bytes.length - 1)
            continue;

         int lineEnd = i + 1; // exclusive, includes the newline
         if (lineEnd - lineStart > deadLetterMaxMessageBytes)
         {
            if (lineStart > chunkStart)
               chunks.add(java.util.Arrays.copyOfRange(bytes, chunkStart, lineStart));
            log.error("Firehose: 1 events lost for '{}' ({}): one event of {} bytes is larger than the dead-letter message limit", streamName, reason, lineEnd - lineStart);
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
            Thread.currentThread().interrupt();
         }
      }

      awaitInFlight();

      for (PendingRetry pending : new ArrayList<>(pendingRetries))
      {
         if (pendingRetries.remove(pending))
            deadLetter(pending.streamName, pending.records, "shutdown", "retry not sent before shutdown");
      }

      closeQuietly(firehoseClient);
      awaitInFlight();

      synchronized (this)
      {
         sqsClosed = true;
      }
      closeQuietly(sqsClient);
   }

   private void awaitInFlight()
   {
      long deadline = System.currentTimeMillis() + retryShutdownWaitMs;
      while (!inFlight.isEmpty())
      {
         long left = deadline - System.currentTimeMillis();
         if (left <= 0)
         {
            log.warn("Firehose: {} calls still outstanding at shutdown", inFlight.size());
            return;
         }
         try
         {
            CompletableFuture.allOf(inFlight.toArray(new CompletableFuture[0])).get(left, TimeUnit.MILLISECONDS);
         }
         catch (InterruptedException e)
         {
            Thread.currentThread().interrupt();
            return;
         }
         catch (Exception e)
         {
            // a failed call is still finished; loop to pick up anything started meanwhile
         }
      }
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
