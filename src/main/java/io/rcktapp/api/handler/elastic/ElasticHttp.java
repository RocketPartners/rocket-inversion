package io.rcktapp.api.handler.elastic;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.http.HttpResponse;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.forty11.web.Web;

/**
 * POSTs a query to Elasticsearch and reads the reply into a String.
 *
 * Replaces Web.post(...) for Elasticsearch queries. Web.post writes every successful reply to a temp file and
 * calls File.deleteOnExit() on it, which adds the file's path to a JVM-wide set that is only cleared when the
 * JVM exits, so the heap grows with every query (LIFT-3887). This class uses the same shared HttpClient as Web
 * (Web.getHttpClient()), so the connection pool and SSL settings do not change.
 */
final class ElasticHttp
{
   private static final Logger                      log      = LoggerFactory.getLogger(ElasticHttp.class);

   /** Aborts a request that runs past maxRequestDuration in total, e.g. a reply that trickles in slowly. */
   private static final ScheduledThreadPoolExecutor deadlines = new ScheduledThreadPoolExecutor(1, r -> {
                                                                 Thread t = new Thread(r, "elastic-http-deadline");
                                                                 t.setDaemon(true);
                                                                 return t;
                                                              });
   static
   {
      deadlines.setRemoveOnCancelPolicy(true); // don't keep a cancelled task per request until its delay ends
   }

   private ElasticHttp()
   {
   }

   /** The status code and body of an Elasticsearch reply, read the way callers used Web.Response. */
   static final class Result
   {
      private final int    code;
      private final String body;

      Result(int code, String body)
      {
         this.code = code;
         this.body = body;
      }

      boolean isSuccess()
      {
         return code >= 200 && code <= 300; // same range Web.Response treats as success
      }

      String getContent()
      {
         return isSuccess() ? body : null;
      }

      String getErrorContent()
      {
         return isSuccess() ? null : body;
      }

      int getCode()
      {
         return code;
      }
   }

   /**
    * @param headers a flat name, value, name, value list, as buildSearchUrlAndHeaders builds it
    * Connect, pool-wait and read are each limited to maxRequestDuration, and the whole request is aborted once
    * it has run for maxRequestDuration, the same total limit the old Web.post(...).get(timeout) call applied.
    * A maxRequestDuration of 0 or less means no limit, as get(0, SECONDS) waited with no limit.
    *
    * @return the reply. A network error or timeout does not throw (Web.post(...).get(timeout) threw a
    *         TimeoutException); it returns a failed Result with code 500, so callers' existing failure branch turns
    *         it into a 500, as the thrown exception did. Its body (getErrorContent()) says what went wrong; a failed
    *         Result's getContent() is null, so check isSuccess() first.
    */
   static Result post(String url, String json, List<String> headers)
   {
      int timeoutMs = Math.max(0, ElasticDb.maxRequestDuration) * 1000; // seconds; 0 = no limit, for HttpClient too

      HttpPost post = new HttpPost(url);
      post.setConfig(RequestConfig.custom()//
                                  .setConnectTimeout(timeoutMs)//
                                  .setConnectionRequestTimeout(timeoutMs)//
                                  .setSocketTimeout(timeoutMs)//
                                  .build());
      post.setEntity(new StringEntity(json, ContentType.APPLICATION_JSON));
      for (int i = 0; i + 1 < headers.size(); i += 2)
         post.setHeader(headers.get(i), headers.get(i + 1));

      AtomicBoolean timedOut = new AtomicBoolean();
      ScheduledFuture<?> deadline = timeoutMs <= 0 ? null : deadlines.schedule(() -> {
         timedOut.set(true);
         post.abort();
      }, timeoutMs, TimeUnit.MILLISECONDS);

      HttpResponse rsp = null;
      try
      {
         rsp = Web.getHttpClient().execute(post);
         String body = rsp.getEntity() == null ? null : EntityUtils.toString(rsp.getEntity(), StandardCharsets.UTF_8);
         return new Result(rsp.getStatusLine().getStatusCode(), body);
      }
      catch (Exception ex)
      {
         String error = timedOut.get() ? "Elasticsearch request timed out after " + ElasticDb.maxRequestDuration + "s" : ex.toString();
         log.warn("Elasticsearch request failed: " + url + ": " + error, ex);
         return new Result(500, error);
      }
      finally
      {
         if (deadline != null)
            deadline.cancel(false);
         if (rsp != null)
            EntityUtils.consumeQuietly(rsp.getEntity()); // returns the connection to the pool
      }
   }
}
