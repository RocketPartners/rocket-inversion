package io.rcktapp.api.handler.firehose;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.firehose.FirehoseAsyncClient;
import software.amazon.awssdk.services.firehose.model.PutRecordBatchRequest;
import software.amazon.awssdk.services.firehose.model.PutRecordBatchResponseEntry;
import software.amazon.awssdk.services.firehose.model.Record;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import io.forty11.web.js.JSArray;
import io.forty11.web.js.JSObject;
import io.rcktapp.api.Action;
import io.rcktapp.api.Api;
import io.rcktapp.api.ApiException;
import io.rcktapp.api.Chain;
import io.rcktapp.api.Collection;
import io.rcktapp.api.Endpoint;
import io.rcktapp.api.Handler;
import io.rcktapp.api.Request;
import io.rcktapp.api.Response;
import io.rcktapp.api.SC;
import io.rcktapp.api.Table;
import io.rcktapp.api.service.Service;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Posts records to a mapped AWS Kinesis Firehose stream.
 * <p>
 * When you PUT/POST a:
 * <ul>
 * <li>a JSON object - it is submitted as a single record
 * <li>a JSON array - each element in the array is submitted as a single record.
 * </ul>
 * <p>
 * Unless <code>prettyPrint</code> is set to <code>true</code> all JSON
 * records are stringified without return characters.
 * <p>
 * All records are always submitted in batches of up to <code>batchMax</code>.
 * You can submit more than <code>batchMax</code> to the handler and it will try to
 * send as many batches as required.
 * <p>
 * If <code>separator</code> is not null (it is '\n' by default) and the
 * stringified record does not end in <code>separator</code>,
 * <code>separator</code> will be appended to the record.
 * <p>
 * If <code>aggregateMaxBytes</code> is greater than 0, the stringified records
 * are combined into as few Firehose records as possible, each at most
 * <code>aggregateMaxBytes</code> UTF-8 bytes. Firehose writes records to S3 back to back,
 * so for streams that deliver to S3 or Redshift without record transformation, the
 * delivered bytes are the same as one record per element. Don't enable it for streams
 * with a Lambda transform, dynamic partitioning, format conversion or an HTTP, Splunk
 * or Snowflake destination: those treat each record as one event. A single element
 * larger than the limit is sent as its own record. It is off (0) by default, and it
 * needs a non-empty <code>separator</code>; without one, records are not combined.
 * <p>
 * Sending never blocks the request. When Firehose answers, entries it rejected
 * (<code>FailedPutCount</code> &gt; 0) are resent up to <code>maxRetries</code> times,
 * after a random delay of up to <code>retryBaseDelayMs</code> &times; 2<sup>attempt</sup>
 * (capped at <code>maxRetryDelayMs</code>). Records that still fail, or whose call fails,
 * go to the FirehoseDb's dead-letter queue (see <code>FirehoseDb.deadLetterQueueUrl</code>),
 * or are logged as lost when there is none. Retries run on the FirehoseDb's retry thread,
 * which <code>FirehoseDb.shutdown()</code> stops.
 * <p>
 * The underlying Firehose stream is mapped to the collection name through
 * the FirehoseDb.includeStreams property.
 *
 * @author wells
 */
public class FirehosePostHandler implements Handler
{
    protected int     batchMax     = 500;
    protected int     fieldCharMax = 10000;
    protected String  separator    = "\n";
    protected boolean prettyPrint  = false;

    /** Max UTF-8 bytes per combined record; 0 or less sends one record per element. Firehose allows 1,000 KiB. */
    protected int     aggregateMaxBytes = 0;
    protected int     maxRetries        = 3;
    protected long    retryBaseDelayMs  = 200;
    protected long    maxRetryDelayMs   = 5000;

    /** Firehose PutRecordBatch limit for the whole request. */
    static final int  BATCH_MAX_BYTES   = 4 * 1024 * 1024;

    /** Firehose limit per record (1,000 KiB). A larger record fails the whole PutRecordBatch call. */
    static final int  FIREHOSE_RECORD_MAX_BYTES = 1_024_000;

    private static final Logger log = LoggerFactory.getLogger(FirehosePostHandler.class);

    private volatile boolean warnedNoSeparator = false;
    private volatile boolean warnedLimitCapped = false;

    @Override
    public void service(Service service, Api api, Endpoint endpoint, Action action, Chain chain, Request req, Response res) throws Exception
    {
        if (!req.isMethod("PUT", "POST"))
            throw new ApiException(SC.SC_400_BAD_REQUEST, "The Firehose handler only supports PUT/POST operations...GET and DELETE don't make sense.");

        String collectionKey = req.getCollectionKey();
        Collection col = api.getCollection(collectionKey, FirehoseDb.class);
        Table table = col.getEntity().getTable();
        String streamName = table.getName();

        FirehoseDb db = (FirehoseDb) table.getDb();
        FirehoseAsyncClient firehose = db.getFirehoseClient();

        JSObject body = req.getJson();

        if (body == null)
            throw new ApiException(SC.SC_400_BAD_REQUEST, "Attempting to post an empty body to a Firehose stream");

        if (!(body instanceof JSArray))
            body = new JSArray(body);

        JSArray array = (JSArray) body;

        try
        {
            List<byte[]> lines = new ArrayList<>();
            for (int i = 0; i < array.length(); i++)
            {
                Object data = array.get(i);

                if (data == null)
                    continue;

                String string;
                if (data instanceof JSObject)
                {
                    JSObject obj = (JSObject) data;
                    for (JSObject.Property property : obj.getProperties())
                    {
                        //firehose has a max field length.. limit here
                        if (property.getValue() instanceof String && ((String) property.getValue()).length() > fieldCharMax)
                        {
                            property.setValue(((String) property.getValue()).substring(0, fieldCharMax));
                        }
                    }
                    string = this.convertJsonFieldNamesToLowercase(obj).toString(prettyPrint);
                }
                else
                {
                    string = data.toString();
                }

                if (separator != null && !string.endsWith(separator))
                    string += separator;

                lines.add(string.getBytes(StandardCharsets.UTF_8));
            }

            boolean combine = aggregateMaxBytes > 0;
            if (combine && (separator == null || separator.isEmpty()))
            {
                // without a separator, combined events would run together ({...}{...}) and break the consumer
                if (!warnedNoSeparator)
                {
                    log.warn("aggregateMaxBytes is set but separator is empty, so records are not combined");
                    warnedNoSeparator = true;
                }
                combine = false;
            }
            List<Record> records = combine ? aggregate(lines) : toRecords(lines);
            sendInBatches(db, firehose, streamName, records);
        }
        catch (Exception e)
        {
            log.error("Error putting records to firehose stream '{}'", streamName, e);
            throw new ApiException(SC.SC_500_INTERNAL_SERVER_ERROR, "Error putting records to firehose stream '" + streamName + "' - " + e.getMessage());
        }

        res.setStatus(SC.SC_201_CREATED);
    }

    List<Record> toRecords(List<byte[]> lines)
    {
        List<Record> records = new ArrayList<>(lines.size());
        for (byte[] line : lines)
            records.add(toRecord(line));
        return records;
    }

    /**
     * Packs whole lines into records of at most aggregateMaxBytes. A line is never split;
     * a line over the limit becomes its own record.
     */
    List<Record> aggregate(List<byte[]> lines)
    {
        int limit = aggregateMaxBytes;
        if (limit > FIREHOSE_RECORD_MAX_BYTES)
        {
            if (!warnedLimitCapped)
            {
                log.warn("aggregateMaxBytes {} is over Firehose's record limit, using {}", aggregateMaxBytes, FIREHOSE_RECORD_MAX_BYTES);
                warnedLimitCapped = true;
            }
            limit = FIREHOSE_RECORD_MAX_BYTES;
        }

        List<Record> records = new ArrayList<>();
        ByteArrayOutputStream current = new ByteArrayOutputStream(); // grows as needed, not pre-sized to the limit
        for (byte[] line : lines)
        {
            if (current.size() > 0 && (long) current.size() + line.length > limit)
            {
                records.add(toRecord(current.toByteArray()));
                current.reset();
            }
            current.write(line, 0, line.length);
        }
        if (current.size() > 0)
            records.add(toRecord(current.toByteArray()));
        return records;
    }

    void sendInBatches(FirehoseDb db, FirehoseAsyncClient firehose, String streamName, List<Record> records)
    {
        List<Record> batch = new ArrayList<>();
        long batchBytes = 0;
        for (Record record : records)
        {
            int size = record.data().asByteArrayUnsafe().length;
            if (size > FIREHOSE_RECORD_MAX_BYTES)
            {
                // Firehose rejects the whole call for this record, so send it alone and keep the other records safe.
                // Send what's already waiting first, to keep request order.
                if (!batch.isEmpty())
                {
                    sendOrDeadLetter(db, firehose, streamName, batch);
                    batch = new ArrayList<>();
                    batchBytes = 0;
                }
                sendOrDeadLetter(db, firehose, streamName, List.of(record));
                continue;
            }
            if (!batch.isEmpty() && (batch.size() >= batchMax || batchBytes + size > BATCH_MAX_BYTES))
            {
                sendOrDeadLetter(db, firehose, streamName, batch);
                batch = new ArrayList<>();
                batchBytes = 0;
            }
            batch.add(record);
            batchBytes += size;
        }
        if (!batch.isEmpty())
            sendOrDeadLetter(db, firehose, streamName, batch);
    }

    /**
     * Sends a batch; if the call throws before Firehose answers (closed client, SDK validation),
     * dead-letters that batch instead of failing the request. Earlier batches may already be on
     * their way, so a 500 would make the player resend them and duplicate rows.
     */
    void sendOrDeadLetter(FirehoseDb db, FirehoseAsyncClient firehose, String streamName, List<Record> batch)
    {
        try
        {
            send(db, firehose, streamName, batch, 0);
        }
        catch (Exception e)
        {
            db.deadLetter(streamName, batch, "send-failed", e.toString(), eventSeparator());
        }
    }

    /**
     * Sends without waiting. When Firehose answers, resends only the entries it rejected,
     * after retryDelayMs(attempt), up to maxRetries times. Records that still fail, and calls
     * that fail outright (the AWS SDK has already retried those), go to the dead-letter queue.
     */
    void send(FirehoseDb db, FirehoseAsyncClient firehose, String streamName, List<Record> records, int attempt)
    {
        // tracked so FirehoseDb.shutdown() waits for the call and its dead-letter handling
        db.track(firehose.putRecordBatch(PutRecordBatchRequest.builder().deliveryStreamName(streamName).records(records).build())//
                .whenComplete((response, error) -> {
                    List<Record> unhandled = records; // dead-lettered if anything below fails unexpectedly
                    try
                    {
                        if (error != null)
                        {
                            unhandled = null;
                            db.deadLetter(streamName, records, "put-failed", error.toString(), eventSeparator());
                            return;
                        }

                        Integer failedPutCount = response.failedPutCount();
                        if (failedPutCount == null || failedPutCount == 0)
                            return;

                        List<Record> failed = new ArrayList<>();
                        String lastError = null;
                        List<PutRecordBatchResponseEntry> entries = response.requestResponses();
                        for (int i = 0; i < entries.size() && i < records.size(); i++)
                        {
                            PutRecordBatchResponseEntry entry = entries.get(i);
                            if (entry.errorCode() != null)
                            {
                                failed.add(records.get(i));
                                lastError = entry.errorCode() + ": " + entry.errorMessage();
                            }
                        }

                        // a record with no response entry has an unknown outcome: treat it as failed so it's retried or dead-lettered
                        for (int i = entries.size(); i < records.size(); i++)
                        {
                            failed.add(records.get(i));
                            if (lastError == null)
                                lastError = "no response entry";
                        }

                        if (failed.size() != failedPutCount)
                            log.warn("Firehose reported {} failed records to '{}', but {} were found failed ({} response entries for {} records)", failedPutCount, streamName, failed.size(), entries.size(), records.size());
                        if (failed.isEmpty())
                            return;
                        unhandled = failed;

                        if (attempt >= maxRetries)
                        {
                            unhandled = null;
                            db.deadLetter(streamName, failed, "retries-exhausted", "rejected after " + attempt + " retries. Last error " + lastError, eventSeparator());
                            return;
                        }

                        long delay = retryDelayMs(attempt);
                        log.warn("Firehose rejected {} of {} records to '{}', retry {} of {} in {} ms. Last error {}", failed.size(), records.size(), streamName, attempt + 1, maxRetries, delay, lastError);
                        boolean scheduled = db.scheduleRetry(streamName, failed, () -> {
                            try
                            {
                                send(db, firehose, streamName, failed, attempt + 1);
                            }
                            catch (Exception e)
                            {
                                // e.g. the client was closed: putRecordBatch throws before returning a future
                                db.deadLetter(streamName, failed, "retry-failed", e.toString(), eventSeparator());
                            }
                        }, delay, eventSeparator());
                        if (!scheduled)
                            db.deadLetter(streamName, failed, "shutdown", "retry not scheduled during shutdown", eventSeparator());
                        unhandled = null;
                    }
                    catch (Exception e)
                    {
                        log.error("Error handling Firehose response for '{}'", streamName, e);
                        if (unhandled != null)
                            db.deadLetter(streamName, unhandled, "handler-error", e.toString(), eventSeparator());
                    }
                }));
    }

    /**
     * The byte that ends each event in a record, so lost records can be split and counted by event.
     * Null when events aren't one per single-byte-separated line (pretty-printed JSON, multi-byte separator).
     */
    Byte eventSeparator()
    {
        if (prettyPrint || separator == null)
            return null;
        byte[] bytes = separator.getBytes(StandardCharsets.UTF_8);
        return bytes.length == 1 ? bytes[0] : null;
    }

    /** Full jitter: a random delay between 0 and min(maxRetryDelayMs, retryBaseDelayMs * 2^attempt). */
    long retryDelayMs(int attempt)
    {
        // clamp bad settings instead of throwing: negative values become 0, and shifts can't overflow
        long cap = Math.min(Math.max(maxRetryDelayMs, 0), Long.MAX_VALUE - 1);
        long base = Math.max(retryBaseDelayMs, 0);
        int shift = Math.min(Math.max(attempt, 0), 20);
        long ceiling = base > (cap >> shift) ? cap : Math.min(cap, base << shift);
        return ThreadLocalRandom.current().nextLong(ceiling + 1);
    }

    private static Record toRecord(byte[] bytes)
    {
        return Record.builder().data(SdkBytes.fromByteArray(bytes)).build();
    }

    // TODO Remove this with upgrade to Snooze 4. Method provided by Tim Collins as a temporary workaround. - Lukas Bradley 6 June 2019
    private JSObject convertJsonFieldNamesToLowercase(JSObject json)
    {
        if (json instanceof JSArray)
        {
            for (Object o : ((JSArray) json).getObjects())
            {
                if (o instanceof JSObject)
                {
                    convertJsonFieldNamesToLowercase((JSObject) o);
                }
            }
        }
        else
        {
            Object obj = null;
            for (String key : json.keySet())
            {
                obj = json.get(key);
                if (obj instanceof JSObject)
                {
                    obj = convertJsonFieldNamesToLowercase((JSObject) obj);
                }

                json.remove(key);
                json.put(key.toLowerCase(), obj);
            }
        }

        return json;
    }

}
