package io.rcktapp.api.handler.firehose;

import io.forty11.j.J;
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
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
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
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FirehoseDbTest
{
    private static final byte NEWLINE = '\n';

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

        db.deadLetter("circleklift-impression", records, "put-failed", "test", NEWLINE).get(1, TimeUnit.SECONDS);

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

        db.deadLetter("circleklift-impression", List.of(record(line), record(line), record(line)), "put-failed", "test", NEWLINE).get(1, TimeUnit.SECONDS);

        verify(sqs, times(3)).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    @Test
    void splitsARecordOverTheMessageLimitAtLineBoundaries() throws Exception
    {
        db.deadLetterMaxMessageBytes = 50;
        String line = "{\"pad\":\"" + "x".repeat(20) + "\"}\n"; // 31 bytes
        String record = line + line + line;

        db.deadLetter("circleklift-impression", List.of(record(record)), "put-failed", "test", NEWLINE).get(1, TimeUnit.SECONDS);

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

        List<byte[]> chunks = db.splitAtLines((small + huge + small).getBytes(StandardCharsets.UTF_8), "s", "r", NEWLINE);

        List<String> text = chunks.stream().map(b -> new String(b, StandardCharsets.UTF_8)).toList();
        assertEquals(List.of(small, small), text);
    }

    @Test
    void countsEventsNotRecords()
    {
        assertEquals(3, FirehoseDb.eventCount("{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n".getBytes(StandardCharsets.UTF_8), NEWLINE));
        assertEquals(2, FirehoseDb.eventCount("{\"a\":1}\n{\"a\":2}".getBytes(StandardCharsets.UTF_8), NEWLINE), "last line without a newline");
        assertEquals(0, FirehoseDb.eventCount(new byte[0], NEWLINE));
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

        broken.deadLetter("circleklift-impression", records("a"), "put-failed", "test", NEWLINE).get(1, TimeUnit.SECONDS);
    }

    @Test
    void withoutAQueueLostRecordsAreOnlyLogged() throws Exception
    {
        db.deadLetterQueueUrl = null;

        db.deadLetter("circleklift-impression", List.of(record("{\"id\":\"a\"}\n")), "retries-exhausted", "test", NEWLINE).get(1, TimeUnit.SECONDS);

        verify(sqs, never()).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    // --- shutdown ---

    @Test
    void shutdownLetsRetriesDueWithinTheWaitRun() throws Exception
    {
        CountDownLatch ran = new CountDownLatch(1);
        assertTrue(db.scheduleRetry("circleklift-impression", records("a"), ran::countDown, 50, NEWLINE));

        db.shutdown();

        assertTrue(ran.await(0, TimeUnit.MILLISECONDS), "retry due in 50 ms ran before shutdown finished");
        verify(sqs, never()).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    @Test
    void shutdownSendsRetriesThatNeverRanToTheDeadLetterQueue()
    {
        AtomicBoolean ran = new AtomicBoolean(false);
        db.scheduleRetry("circleklift-impression", records("a"), () -> ran.set(true), 60_000, NEWLINE);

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
        db.track(call.whenComplete((r, e) -> db.deadLetter("circleklift-impression", records("a"), "put-failed", "late failure", NEWLINE)));
        new Thread(() -> {
            J.sleep(100);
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
        db.track(call.whenComplete((r, e) -> db.deadLetter("circleklift-impression", records("a"), "put-failed", String.valueOf(e), NEWLINE)));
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

        assertFalse(db.scheduleRetry("circleklift-impression", records("a"), () -> {}, 10, NEWLINE));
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

    // --- the default message size ---

    @Test
    void theDefaultMessageLimitIsSafeForA256KiBQueue() throws Exception
    {
        FirehoseDb fresh = new FirehoseDb();
        assertEquals(250_000, fresh.deadLetterMaxMessageBytes);

        // a ~600 KB record is split into messages that all fit a 256 KiB queue
        db.deadLetterMaxMessageBytes = fresh.deadLetterMaxMessageBytes;
        String line = "x".repeat(99_999) + "\n";
        db.deadLetter("circleklift-impression", List.of(record(line.repeat(6))), "put-failed", "test", NEWLINE).get(1, TimeUnit.SECONDS);

        ArgumentCaptor<SendMessageBatchRequest> sent = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        verify(sqs, atLeastOnce()).sendMessageBatch(sent.capture());
        for (SendMessageBatchRequest request : sent.getAllValues())
            for (SendMessageBatchRequestEntry entry : request.entries())
                assertTrue(entry.messageBody().getBytes(StandardCharsets.UTF_8).length <= 250_000);
    }

    // --- entries SQS reports as failed ---

    @Test
    void resendsOnlyTheEntriesSqsFailedAndThatWereNotTheSendersFault() throws Exception
    {
        db.deadLetterRetryBaseDelayMs = 0;
        when(sqs.sendMessageBatch(any(SendMessageBatchRequest.class)))//
              .thenReturn(CompletableFuture.completedFuture(response(failed("1", false), failed("2", true))))//
              .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));

        db.deadLetter("circleklift-impression", List.of(record("{\"id\":\"a\"}\n"), record("{\"id\":\"b\"}\n"), record("{\"id\":\"c\"}\n")), "put-failed", "test", NEWLINE).get(2, TimeUnit.SECONDS);

        ArgumentCaptor<SendMessageBatchRequest> sent = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        verify(sqs, times(2)).sendMessageBatch(sent.capture());
        assertEquals(3, sent.getAllValues().get(0).entries().size());
        assertEquals(1, sent.getAllValues().get(1).entries().size());
        assertEquals("1", sent.getAllValues().get(1).entries().get(0).id());
        assertTrue(sent.getAllValues().get(1).entries().get(0).messageBody().contains("\"b\""));
    }

    @Test
    void doesNotResendAnEntryThatFailedBecauseOfTheSender() throws Exception
    {
        db.deadLetterRetryBaseDelayMs = 0;
        when(sqs.sendMessageBatch(any(SendMessageBatchRequest.class))).thenReturn(CompletableFuture.completedFuture(response(failed("0", true))));

        db.deadLetter("circleklift-impression", records("a"), "put-failed", "test", NEWLINE).get(2, TimeUnit.SECONDS);

        verify(sqs, times(1)).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    @Test
    void givesUpAfterTheConfiguredNumberOfResends() throws Exception
    {
        db.deadLetterRetryBaseDelayMs = 0;
        db.deadLetterMaxRetries = 2;
        when(sqs.sendMessageBatch(any(SendMessageBatchRequest.class))).thenReturn(CompletableFuture.completedFuture(response(failed("0", false))));

        db.deadLetter("circleklift-impression", records("a"), "put-failed", "test", NEWLINE).get(2, TimeUnit.SECONDS);

        verify(sqs, times(3)).sendMessageBatch(any(SendMessageBatchRequest.class)); // the first send and two resends
    }

    @Test
    void resendDelayIsRandomAndCapped()
    {
        db.deadLetterRetryBaseDelayMs = 200;
        db.deadLetterMaxRetryDelayMs = 5000;
        for (int attempt = 0; attempt <= 100; attempt++)
        {
            long ceiling = Math.min(5000, 200L << Math.min(attempt, 20));
            for (int i = 0; i < 50; i++)
            {
                long delay = db.deadLetterRetryDelayMs(attempt);
                assertTrue(delay >= 0 && delay <= ceiling, "attempt " + attempt + " delay " + delay);
            }
        }
        db.deadLetterRetryBaseDelayMs = -5;
        db.deadLetterMaxRetryDelayMs = -5;
        assertEquals(0, db.deadLetterRetryDelayMs(3));
    }

    @Test
    void shutdownWaitsForAResendBeforeClosingSqs() throws Exception
    {
        db.deadLetterRetryBaseDelayMs = 60_000; // would stall shutdown if it waited out the backoff
        CompletableFuture<SendMessageBatchResponse> first = new CompletableFuture<>();
        when(sqs.sendMessageBatch(any(SendMessageBatchRequest.class)))//
              .thenReturn(first)//
              .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));

        db.deadLetter("circleklift-impression", records("a"), "put-failed", "test", NEWLINE);
        Thread stopper = new Thread(db::shutdown);
        stopper.start();
        Thread.sleep(100); // shutdown is now waiting for the first send
        first.complete(response(failed("0", false)));
        stopper.join(3000);

        assertFalse(stopper.isAlive());
        InOrder order = inOrder(sqs);
        order.verify(sqs, times(2)).sendMessageBatch(any(SendMessageBatchRequest.class));
        order.verify(sqs).close();
    }

    // --- an interrupt during shutdown ---

    @Test
    void anInterruptDoesNotCutTheShutdownWaitsShortAndIsRestoredAtTheEnd() throws Exception
    {
        CompletableFuture<Void> outstanding = db.track(new CompletableFuture<>());
        AtomicLong completedAt = new AtomicLong();
        AtomicLong closedAt = new AtomicLong();
        doAnswer(invocation -> {
            closedAt.set(System.nanoTime());
            return null;
        }).when(sqs).close();

        AtomicBoolean flagRestored = new AtomicBoolean();
        Thread stopper = new Thread(() -> {
            Thread.currentThread().interrupt(); // interrupted before and during the waits
            db.shutdown();
            flagRestored.set(Thread.currentThread().isInterrupted());
        });
        stopper.start();
        Thread.sleep(100);
        completedAt.set(System.nanoTime());
        outstanding.complete(null);
        stopper.join(3000);

        assertFalse(stopper.isAlive());
        assertTrue(closedAt.get() > completedAt.get(), "SQS must not be closed while a call is still outstanding");
        assertTrue(flagRestored.get(), "the interrupt flag is restored once, at the end");
    }

    private static BatchResultErrorEntry failed(String id, boolean senderFault)
    {
        return BatchResultErrorEntry.builder().id(id).code("InternalError").message("try again").senderFault(senderFault).build();
    }

    private static SendMessageBatchResponse response(BatchResultErrorEntry... failed)
    {
        return SendMessageBatchResponse.builder().failed(failed).build();
    }

    private static List<Record> records(String id)
    {
        return List.of(record("{\"id\":\"" + id + "\"}\n"));
    }

    private static Record record(String text)
    {
        return Record.builder().data(SdkBytes.fromByteArray(text.getBytes(StandardCharsets.UTF_8))).build();
    }
}
