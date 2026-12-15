package io.rcktapp.api.handler.firehose;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.firehose.FirehoseAsyncClient;
import software.amazon.awssdk.services.firehose.model.Record;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class FirehoseDbTest
{
    @Mock private FirehoseAsyncClient firehose;
    @Mock private SqsAsyncClient      sqs;

    private FirehoseDb db;

    @BeforeEach
    void setUp()
    {
        db = new FirehoseDb();
        db.firehoseClient = firehose;
        db.sqsClient = sqs;
        db.deadLetterQueueUrl = "https://sqs.us-east-1.amazonaws.com/000000000000/firehose-dlq";
        db.retryShutdownWaitMs = 300;
        lenient().when(sqs.sendMessageBatch(any(SendMessageBatchRequest.class))).thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));
    }

    // --- dead-letter sends ---

    @Test
    void sendsLostRecordsInBatchesOfTen() throws Exception
    {
        List<Record> records = new ArrayList<>();
        for (int i = 0; i < 25; i++)
            records.add(record("{\"id\":" + i + "}\n"));

        db.deadLetter("circleklift-impression", records, "put-failed", "test").get(1, TimeUnit.SECONDS);

        ArgumentCaptor<SendMessageBatchRequest> captor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        verify(sqs, times(3)).sendMessageBatch(captor.capture());
        assertEquals(List.of(10, 10, 5), captor.getAllValues().stream().map(r -> r.entries().size()).toList());
        SendMessageBatchRequestEntry first = captor.getAllValues().get(0).entries().get(0);
        assertEquals("{\"id\":0}\n", first.messageBody());
        assertEquals("circleklift-impression", first.messageAttributes().get("stream").stringValue());
        assertEquals("put-failed", first.messageAttributes().get("reason").stringValue());
    }

    @Test
    void keepsEachBatchCallWithinTheMessageLimit() throws Exception
    {
        db.deadLetterMaxMessageBytes = 50;
        String line = "{\"pad\":\"" + "x".repeat(20) + "\"}\n"; // 31 bytes, so only one fits per batch

        db.deadLetter("circleklift-impression", List.of(record(line), record(line), record(line)), "put-failed", "test").get(1, TimeUnit.SECONDS);

        verify(sqs, times(3)).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    @Test
    void splitsARecordOverTheMessageLimitAtLineBoundaries() throws Exception
    {
        db.deadLetterMaxMessageBytes = 50;
        String line = "{\"pad\":\"" + "x".repeat(20) + "\"}\n"; // 31 bytes
        String record = line + line + line;

        db.deadLetter("circleklift-impression", List.of(record(record)), "put-failed", "test").get(1, TimeUnit.SECONDS);

        ArgumentCaptor<SendMessageBatchRequest> captor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        verify(sqs, times(3)).sendMessageBatch(captor.capture()); // one 31-byte message per 50-byte batch
        List<String> bodies = captor.getAllValues().stream().flatMap(r -> r.entries().stream()).map(SendMessageBatchRequestEntry::messageBody).toList();
        assertEquals(List.of(line, line, line), bodies, "each message holds whole lines only");
    }

    @Test
    void dropsOnlyTheEventThatIsLargerThanTheLimit()
    {
        db.deadLetterMaxMessageBytes = 50;
        String small = "{\"id\":1}\n";
        String huge = "{\"pad\":\"" + "x".repeat(100) + "\"}\n";

        List<byte[]> chunks = db.splitAtLines((small + huge + small).getBytes(StandardCharsets.UTF_8), "s", "r");

        List<String> text = chunks.stream().map(b -> new String(b, StandardCharsets.UTF_8)).toList();
        assertEquals(List.of(small, small), text);
    }

    @Test
    void countsEventsNotRecords()
    {
        assertEquals(3, FirehoseDb.eventCount("{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n".getBytes(StandardCharsets.UTF_8)));
        assertEquals(2, FirehoseDb.eventCount("{\"a\":1}\n{\"a\":2}".getBytes(StandardCharsets.UTF_8)), "last line without a newline");
        assertEquals(0, FirehoseDb.eventCount(new byte[0]));
    }

    @Test
    void splitsOnTheHandlersSeparator()
    {
        db.deadLetterMaxMessageBytes = 10;

        List<byte[]> chunks = db.splitAtLines("aaaa,bbbb,cccc,".getBytes(StandardCharsets.UTF_8), "s", "r", (byte) ',');

        assertEquals(List.of("aaaa,bbbb,", "cccc,"), chunks.stream().map(b -> new String(b, StandardCharsets.UTF_8)).toList());
        assertEquals(3, FirehoseDb.eventCount("aaaa,bbbb,cccc,".getBytes(StandardCharsets.UTF_8), (byte) ','));
    }

    @Test
    void withNoKnownSeparatorAnOversizedRecordIsNotSplit() throws Exception
    {
        db.deadLetterMaxMessageBytes = 10;
        String pretty = "{\n  \"id\": \"a\"\n}\n"; // one pretty-printed event spanning lines, 18 bytes

        db.deadLetter("circleklift-impression", List.of(record(pretty)), "put-failed", "test", null).get(1, TimeUnit.SECONDS);

        verify(sqs, never()).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    @Test
    void deadLetterNeverThrowsEvenIfTheSqsClientCannotBeBuilt() throws Exception
    {
        FirehoseDb broken = new FirehoseDb()
        {
            @Override
            public SqsAsyncClient getSqsClient()
            {
                throw new IllegalStateException("Unable to load region");
            }
        };

        broken.deadLetter("circleklift-impression", records("a"), "put-failed", "test").get(1, TimeUnit.SECONDS);
    }

    @Test
    void withoutAQueueLostRecordsAreOnlyLogged() throws Exception
    {
        db.deadLetterQueueUrl = null;

        db.deadLetter("circleklift-impression", List.of(record("{\"id\":\"a\"}\n")), "retries-exhausted", "test").get(1, TimeUnit.SECONDS);

        verify(sqs, never()).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    // --- shutdown ---

    @Test
    void shutdownLetsRetriesDueWithinTheWaitRun() throws Exception
    {
        CountDownLatch ran = new CountDownLatch(1);
        assertTrue(db.scheduleRetry("circleklift-impression", records("a"), ran::countDown, 50));

        db.shutdown();

        assertTrue(ran.await(0, TimeUnit.MILLISECONDS), "retry due in 50 ms ran before shutdown finished");
        verify(sqs, never()).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    @Test
    void shutdownSendsRetriesThatNeverRanToTheDeadLetterQueue()
    {
        AtomicBoolean ran = new AtomicBoolean(false);
        db.scheduleRetry("circleklift-impression", records("a"), () -> ran.set(true), 60_000);

        db.shutdown();

        assertFalse(ran.get());
        ArgumentCaptor<SendMessageBatchRequest> captor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        verify(sqs).sendMessageBatch(captor.capture());
        SendMessageBatchRequestEntry entry = captor.getValue().entries().get(0);
        assertEquals("shutdown", entry.messageAttributes().get("reason").stringValue());
        assertEquals("{\"id\":\"a\"}\n", entry.messageBody());
    }

    @Test
    void shutdownWaitsForOutstandingCallsBeforeClosing() throws Exception
    {
        CompletableFuture<Void> call = new CompletableFuture<>();
        db.track(call.whenComplete((r, e) -> db.deadLetter("circleklift-impression", records("a"), "put-failed", "late failure")));
        new Thread(() -> {
            sleep(100);
            call.completeExceptionally(new RuntimeException("ServiceUnavailable"));
        }).start();

        db.shutdown();

        InOrder order = inOrder(sqs, firehose);
        order.verify(sqs).sendMessageBatch(any(SendMessageBatchRequest.class));
        order.verify(firehose).close();
        order.verify(sqs).close();
    }

    @Test
    void callsCutOffByClosingFirehoseAreDeadLetteredBeforeSqsCloses()
    {
        db.retryShutdownWaitMs = 100;
        CompletableFuture<Void> call = new CompletableFuture<>(); // never answers on its own
        db.track(call.whenComplete((r, e) -> db.deadLetter("circleklift-impression", records("a"), "put-failed", String.valueOf(e))));
        doAnswer(inv -> call.completeExceptionally(new IllegalStateException("client closed"))).when(firehose).close();

        db.shutdown();

        InOrder order = inOrder(sqs, firehose);
        order.verify(firehose).close();
        order.verify(sqs).sendMessageBatch(any(SendMessageBatchRequest.class));
        order.verify(sqs).close();
    }

    @Test
    void retriesCanNotBeScheduledAfterShutdown()
    {
        db.shutdown();

        assertFalse(db.scheduleRetry("circleklift-impression", records("a"), () -> {}, 10));
    }

    @Test
    void noNewSqsClientIsCreatedAfterShutdown()
    {
        db.sqsClient = null; // nothing failed before shutdown

        db.shutdown();

        assertNull(db.getSqsClient());
    }

    @Test
    void shutdownClosesBothClients()
    {
        db.shutdown();

        verify(firehose).close();
        verify(sqs).close();
    }

    private static List<Record> records(String id)
    {
        return List.of(record("{\"id\":\"" + id + "\"}\n"));
    }

    private static Record record(String text)
    {
        return Record.builder().data(SdkBytes.fromByteArray(text.getBytes(StandardCharsets.UTF_8))).build();
    }

    private static void sleep(long ms)
    {
        try
        {
            Thread.sleep(ms);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
    }
}
