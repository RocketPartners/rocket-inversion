package io.rcktapp.api.handler.elastic;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.github.tomakehurst.wiremock.WireMockServer;

public class TestElasticHttp
{
   static WireMockServer server;
   static int            savedMaxRequestDuration;

   static final String       QUERY   = "{\"query\":{\"match_all\":{}}}";
   static final List<String> HEADERS = Arrays.asList("Authorization", "Basic abc");

   @BeforeAll
   static void startServer()
   {
      server = new WireMockServer(options().dynamicPort());
      server.start();
   }

   @AfterAll
   static void stopServer()
   {
      server.stop();
   }

   @BeforeEach
   void shortTimeout()
   {
      savedMaxRequestDuration = ElasticDb.maxRequestDuration;
      ElasticDb.maxRequestDuration = 1; // seconds
      server.resetAll();
   }

   @AfterEach
   void restoreTimeout()
   {
      ElasticDb.maxRequestDuration = savedMaxRequestDuration;
   }

   String url()
   {
      return "http://localhost:" + server.port() + "/images/_search";
   }

   @Test
   void ok_returnsBody_andSendsQueryAndHeaders()
   {
      server.stubFor(post(urlEqualTo("/images/_search"))//
                                                         .withHeader("Authorization", equalTo("Basic abc"))//
                                                         .withRequestBody(equalToJson(QUERY))//
                                                         .willReturn(aResponse().withStatus(200).withBody("{\"hits\":{}}")));

      ElasticHttp.Result r = ElasticHttp.post(url(), QUERY, HEADERS);

      assertTrue(r.isSuccess());
      assertEquals(200, r.getCode());
      assertEquals("{\"hits\":{}}", r.getContent());
      assertNull(r.getErrorContent());
   }

   @Test
   void notFound_returnsFailedResult_withElasticCodeAndBody()
   {
      server.stubFor(post(urlEqualTo("/images/_search")).willReturn(aResponse().withStatus(404).withBody("no such index")));

      ElasticHttp.Result r = ElasticHttp.post(url(), QUERY, HEADERS);

      assertFalse(r.isSuccess());
      assertEquals(404, r.getCode());
      assertNull(r.getContent());
      assertEquals("no such index", r.getErrorContent());
   }

   @Test
   void readTimeout_returns500_insteadOfThrowing()
   {
      server.stubFor(post(urlEqualTo("/images/_search")).willReturn(aResponse().withStatus(200).withBody("{}").withFixedDelay(3000)));

      ElasticHttp.Result r = ElasticHttp.post(url(), QUERY, HEADERS);

      assertFalse(r.isSuccess());
      assertEquals(500, r.getCode());
      assertNull(r.getContent());
      assertTrue(r.getErrorContent().contains("timed out"), r.getErrorContent());
   }

   @Test
   void slowTricklingReply_isCutOffAtTotalLimit()
   {
      // 30 chunks 100 ms apart: no single read waits 1 s, but the whole reply takes 3 s
      server.stubFor(post(urlEqualTo("/images/_search")).willReturn(aResponse().withStatus(200).withBody("{\"hits\":\"" + "x".repeat(300) + "\"}").withChunkedDribbleDelay(30, 3000)));

      long start = System.currentTimeMillis();
      ElasticHttp.Result r = ElasticHttp.post(url(), QUERY, HEADERS);
      long tookMs = System.currentTimeMillis() - start;

      assertFalse(r.isSuccess());
      assertEquals(500, r.getCode());
      assertEquals("Elasticsearch request timed out after 1s", r.getErrorContent());
      assertTrue(tookMs < 2500, "took " + tookMs + " ms");
   }

   @Test
   void zeroMaxRequestDuration_meansNoLimit()
   {
      // the old Web.post(...).get(0, SECONDS) waited with no limit; 0 must not abort every request
      ElasticDb.maxRequestDuration = 0;
      server.stubFor(post(urlEqualTo("/images/_search")).willReturn(aResponse().withStatus(200).withBody("{}").withFixedDelay(1500)));

      ElasticHttp.Result r = ElasticHttp.post(url(), QUERY, HEADERS);

      assertTrue(r.isSuccess(), r.getErrorContent());
      assertEquals("{}", r.getContent());
   }

   @Test
   void connectionRefused_returns500_withErrorText()
   {
      String deadUrl = "http://localhost:1/images/_search";

      ElasticHttp.Result r = ElasticHttp.post(deadUrl, QUERY, HEADERS);

      assertFalse(r.isSuccess());
      assertEquals(500, r.getCode());
      assertTrue(r.getErrorContent() != null && !r.getErrorContent().isEmpty());
   }
}
