package io.rcktapp.api.handler.firehose;

import io.forty11.web.js.JSArray;
import io.forty11.web.js.JSObject;
import io.rcktapp.api.Action;
import io.rcktapp.api.Api;
import io.rcktapp.api.Chain;
import io.rcktapp.api.Collection;
import io.rcktapp.api.Endpoint;
import io.rcktapp.api.Entity;
import io.rcktapp.api.Request;
import io.rcktapp.api.Response;
import io.rcktapp.api.Table;
import io.rcktapp.api.service.Service;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.firehose.FirehoseAsyncClient;
import software.amazon.awssdk.services.firehose.model.PutRecordBatchRequest;
import software.amazon.awssdk.services.firehose.model.PutRecordBatchResponse;
import software.amazon.awssdk.services.firehose.model.PutRecordBatchResponseEntry;
import software.amazon.awssdk.services.firehose.model.Record;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FirehosePostHandlerTest
{
    private static final int LIMIT = 1_000_000;

    @Mock private Service             service;
    @Mock private Api                 api;
    @Mock private Endpoint            endpoint;
    @Mock private Action              action;
    @Mock private Chain               chain;
    @Mock private Request             req;
    @Mock private Collection          collection;
    @Mock private Entity              entity;
    @Mock private Table               table;
    @Mock private FirehoseDb          db;
    @Mock private FirehoseAsyncClient firehose;

    private FirehosePostHandler handler;

    @BeforeEach
    void setUp()
    {
        handler = new FirehosePostHandler();
        handler.retryBaseDelayMs = 1;

        lenient().when(req.isMethod("PUT", "POST")).thenReturn(true);
        lenient().when(req.getCollectionKey()).thenReturn("impressions");
        lenient().when(api.getCollection("impressions", FirehoseDb.class)).thenReturn(collection);
        lenient().when(collection.getEntity()).thenReturn(entity);
        lenient().when(entity.getTable()).thenReturn(table);
        lenient().when(table.getName()).thenReturn("circleklift-impression");
        lenient().when(table.getDb()).thenReturn(db);
        lenient().when(db.getFirehoseClient()).thenReturn(firehose);
        answerWith(request -> response(request, -1));
    }

    @Test
    void combinesEachRequestsEventsIntoOneRecord()
    {
        handler.aggregateMaxBytes = LIMIT;

        post(events(300, 500));

        List<PutRecordBatchRequest> sent = captureCalls(1);
        assertEquals(1, sent.get(0).records().size());
        String record = text(sent.get(0).records().get(0));
        assertEquals(300, record.split("\n", -1).length - 1);
        assertTrue(record.endsWith("}\n"));
    }

    @Test
    void deliversTheSameBytesAsOneRecordPerEvent()
    {
        post(events(300, 500));
        byte[] perEvent = concat(captureCalls(1));
        clearInvocations(firehose);

        handler.aggregateMaxBytes = LIMIT;
        post(events(300, 500));
        byte[] combined = concat(captureCalls(1));

        assertArrayEquals(perEvent, combined);
    }

    @Test
    void staysUnderTheLimitWithoutSplittingEvents()
    {
        handler.aggregateMaxBytes = LIMIT;

        post(events(2_500, 1_000)); // ~2.5 MB of one type

        List<Record> records = captureCalls(1).get(0).records();
        assertEquals(3, records.size());
        int lines = 0;
        for (Record r : records)
        {
            String text = text(r);
            assertTrue(r.data().asByteArray().length <= LIMIT);
            assertTrue(text.startsWith("{") && text.endsWith("}\n"), "no event split across records");
            lines += text.split("\n", -1).length - 1;
        }
        assertEquals(2_500, lines);
    }

    @Test
    void measuresTheLimitInUtf8Bytes()
    {
        handler.aggregateMaxBytes = 1_000;
        List<Object> events = new ArrayList<>();
        for (int i = 0; i < 20; i++)
            events.add(new JSObject("id", i, "storeName", "Dépanneur Café Élégant Hôtel"));

        post(events);

        for (Record r : captureCalls(1).get(0).records())
        {
            byte[] bytes = r.data().asByteArray();
            assertTrue(bytes.length <= 1_000, "record is " + bytes.length + " UTF-8 bytes");
        }
    }

    @Test
    void sendsAnEventOverTheLimitAsItsOwnRecord()
    {
        handler.aggregateMaxBytes = 1_000;
        List<Object> events = new ArrayList<>();
        events.add(new JSObject("id", 1, "pad", "a"));
        events.add(new JSObject("id", 2, "pad", repeat('b', 3_000)));
        events.add(new JSObject("id", 3, "pad", "c"));

        post(events);

        List<Record> records = captureCalls(1).get(0).records();
        assertEquals(3, records.size());
        assertTrue(records.get(1).data().asByteArray().length > 1_000);
        assertEquals(1, text(records.get(1)).split("\n", -1).length - 1);
    }

    @Test
    void capsTheLimitAtFirehosesRecordLimit()
    {
        handler.aggregateMaxBytes = 2_000_000;

        post(events(2_100, 1_000)); // ~2.1 MB

        for (Record r : captureCalls(1).get(0).records())
            assertTrue(r.data().asByteArray().length <= FirehosePostHandler.FIREHOSE_RECORD_MAX_BYTES);
    }

    @Test
    void warnsOnceWhenTheLimitIsCapped()
    {
        Logger logger = (Logger) LoggerFactory.getLogger(FirehosePostHandler.class);
        List<String> warnings = new java.util.concurrent.CopyOnWriteArrayList<>();
        AppenderBase<ILoggingEvent> appender = new AppenderBase<>()
        {
            @Override
            protected void append(ILoggingEvent event)
            {
                if (event.getFormattedMessage().contains("over Firehose's record limit"))
                    warnings.add(event.getFormattedMessage());
            }
        };
        appender.start();
        logger.addAppender(appender);
        try
        {
            handler.aggregateMaxBytes = 2_000_000;

            post(events(10, 100));
            post(events(10, 100));

            assertEquals(1, warnings.size());
        }
        finally
        {
            logger.detachAppender(appender);
        }
    }

    @Test
    void sendsARecordOverFirehosesLimitInACallOfItsOwn()
    {
        handler.aggregateMaxBytes = LIMIT;
        handler.fieldCharMax = 2_000_000;
        List<Object> events = new ArrayList<>(events(3_000, 500));
        events.add(1_500, new JSObject("id", "huge", "pad", repeat('h', 1_200_000)));

        post(events);

        List<PutRecordBatchRequest> sent = captureCalls(3); // events before it, the oversized record alone, events after it
        PutRecordBatchRequest alone = sent.get(1);
        assertEquals(1, alone.records().size());
        assertTrue(alone.records().get(0).data().asByteArray().length > FirehosePostHandler.FIREHOSE_RECORD_MAX_BYTES);
        long lines = 0;
        for (PutRecordBatchRequest rest : List.of(sent.get(0), sent.get(2)))
        {
            for (Record r : rest.records())
            {
                assertTrue(r.data().asByteArray().length <= LIMIT);
                lines += text(r).chars().filter(c -> c == '\n').count();
            }
        }
        assertEquals(3_000, lines);
    }

    @Test
    void keepsRequestOrderAroundARecordOverFirehosesLimit()
    {
        handler.aggregateMaxBytes = LIMIT;
        handler.fieldCharMax = 2_000_000;
        List<Object> events = new ArrayList<>();
        events.add(new JSObject("id", "a"));
        events.add(new JSObject("id", "b"));
        events.add(new JSObject("id", "huge", "pad", repeat('h', 1_200_000)));
        events.add(new JSObject("id", "c"));

        post(events);

        List<PutRecordBatchRequest> sent = captureCalls(3);
        assertTrue(text(sent.get(0).records().get(0)).contains("\"a\"") && text(sent.get(0).records().get(0)).contains("\"b\""), "a and b first");
        assertTrue(text(sent.get(1).records().get(0)).contains("\"huge\""), "then the oversized record");
        assertTrue(text(sent.get(2).records().get(0)).contains("\"c\""), "then c");
    }

    @Test
    void doesNotCombineRecordsWithoutASeparator()
    {
        handler.aggregateMaxBytes = LIMIT;
        handler.separator = null;

        post(events(3, 100));

        List<Record> records = captureCalls(1).get(0).records();
        assertEquals(3, records.size());
        for (Record r : records)
            assertEquals(1, text(r).split("\\{\"", -1).length - 1, "one event per record");
    }

    @Test
    void sendsOneRecordPerEventWhenTheLimitIsNotSet()
    {
        post(events(3, 100));

        assertEquals(3, captureCalls(1).get(0).records().size());
    }

    @Test
    void keepsTheFiveHundredRecordBatchLimit()
    {
        post(events(1_200, 100));

        List<PutRecordBatchRequest> sent = captureCalls(3);
        assertEquals(500, sent.get(0).records().size());
        assertEquals(500, sent.get(1).records().size());
        assertEquals(200, sent.get(2).records().size());
    }

    @Test
    void resendsOnlyTheRejectedRecords()
    {
        List<PutRecordBatchRequest> seen = new ArrayList<>();
        answerWith(request -> {
            seen.add(request);
            return response(request, seen.size() == 1 ? 1 : -1); // first answer rejects record #1
        });

        post(events(3, 100));

        List<PutRecordBatchRequest> sent = captureCalls(2);
        assertEquals(3, sent.get(0).records().size());
        assertEquals(1, sent.get(1).records().size());
        assertEquals(sent.get(0).records().get(1), sent.get(1).records().get(0));
    }

    @Test
    void stopsAfterThreeRetries()
    {
        answerWith(request -> response(request, 0)); // always rejects the first record

        post(events(2, 100));

        verify(firehose, timeout(2_000).times(4)).putRecordBatch(any(PutRecordBatchRequest.class));
        verify(firehose, after(200).times(4)).putRecordBatch(any(PutRecordBatchRequest.class));
    }

    @Test
    void logsLostRecordsWhenARetryCannotBeSent() throws Exception
    {
        Logger logger = (Logger) LoggerFactory.getLogger(FirehosePostHandler.class);
        CountDownLatch lost = new CountDownLatch(1);
        AtomicReference<String> lostMessage = new AtomicReference<>();
        AppenderBase<ILoggingEvent> appender = new AppenderBase<>()
        {
            @Override
            protected void append(ILoggingEvent event)
            {
                if (event.getFormattedMessage().contains("records lost"))
                {
                    lostMessage.set(event.getFormattedMessage());
                    lost.countDown();
                }
            }
        };
        appender.start();
        logger.addAppender(appender);
        try
        {
            List<PutRecordBatchRequest> seen = new ArrayList<>();
            when(firehose.putRecordBatch(any(PutRecordBatchRequest.class))).thenAnswer(inv -> {
                seen.add(inv.getArgument(0));
                if (seen.size() > 1)
                    throw new IllegalStateException("client is closed"); // the retry fails before a future exists
                return CompletableFuture.completedFuture(response(inv.getArgument(0), 1));
            });

            post(events(3, 100));

            assertTrue(lost.await(2, TimeUnit.SECONDS), "expected a 'records lost' error");
            assertTrue(lostMessage.get().contains("1 records lost") && lostMessage.get().contains("client is closed"), lostMessage.get());
        }
        finally
        {
            logger.detachAppender(appender);
        }
    }

    @Test
    void returns201WithoutWaitingForFirehose()
    {
        when(firehose.putRecordBatch(any(PutRecordBatchRequest.class))).thenReturn(new CompletableFuture<>()); // never answers

        Response res = post(events(3, 100));

        assertEquals(201, res.getStatusCode());
    }

    // --- helpers ---

    private Response post(List<Object> events)
    {
        when(req.getJson()).thenReturn(new JSArray(events));
        Response res = new Response();
        try
        {
            handler.service(service, api, endpoint, action, chain, req, res);
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
        return res;
    }

    private List<Object> events(int count, int approxBytes)
    {
        List<Object> events = new ArrayList<>();
        for (int i = 0; i < count; i++)
            events.add(new JSObject("playerCode", "ca-3068054-1", "adId", i, "pad", repeat('x', Math.max(1, approxBytes - 60))));
        return events;
    }

    private void answerWith(Function<PutRecordBatchRequest, PutRecordBatchResponse> answer)
    {
        lenient().when(firehose.putRecordBatch(any(PutRecordBatchRequest.class)))
                 .thenAnswer(inv -> CompletableFuture.completedFuture(answer.apply(inv.getArgument(0))));
    }

    /** rejectIndex = -1 accepts everything; otherwise that entry gets an errorCode. */
    private static PutRecordBatchResponse response(PutRecordBatchRequest request, int rejectIndex)
    {
        List<PutRecordBatchResponseEntry> entries = new ArrayList<>();
        for (int i = 0; i < request.records().size(); i++)
        {
            entries.add(i == rejectIndex
                    ? PutRecordBatchResponseEntry.builder().errorCode("ServiceUnavailableException").errorMessage("Slow down.").build()
                    : PutRecordBatchResponseEntry.builder().recordId("id-" + i).build());
        }
        int failed = rejectIndex >= 0 && rejectIndex < entries.size() ? 1 : 0;
        return PutRecordBatchResponse.builder().failedPutCount(failed).requestResponses(entries).build();
    }

    private List<PutRecordBatchRequest> captureCalls(int expected)
    {
        ArgumentCaptor<PutRecordBatchRequest> captor = ArgumentCaptor.forClass(PutRecordBatchRequest.class);
        verify(firehose, timeout(2_000).times(expected)).putRecordBatch(captor.capture());
        return captor.getAllValues();
    }

    private static byte[] concat(List<PutRecordBatchRequest> requests)
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (PutRecordBatchRequest request : requests)
            for (Record r : request.records())
                out.writeBytes(r.data().asByteArray());
        return out.toByteArray();
    }

    private static String text(Record r)
    {
        return new String(r.data().asByteArray(), StandardCharsets.UTF_8);
    }

    private static String repeat(char c, int n)
    {
        return String.valueOf(c).repeat(n);
    }
}
