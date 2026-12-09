package io.rcktapp.api.handler.elastic;

import java.nio.charset.StandardCharsets;
import java.util.List;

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
   private static final Logger log = LoggerFactory.getLogger(ElasticHttp.class);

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
    * @return the reply; a network error or timeout returns a failed Result with code 500 instead of throwing,
    *         as Web.post did, so callers keep their existing error handling
    */
   static Result post(String url, String json, List<String> headers)
   {
      int timeoutMs = ElasticDb.maxRequestDuration * 1000; // maxRequestDuration is in seconds

      HttpPost post = new HttpPost(url);
      post.setConfig(RequestConfig.custom()//
                                  .setConnectTimeout(timeoutMs)//
                                  .setConnectionRequestTimeout(timeoutMs)//
                                  .setSocketTimeout(timeoutMs)//
                                  .build());
      post.setEntity(new StringEntity(json, ContentType.APPLICATION_JSON));
      for (int i = 0; i + 1 < headers.size(); i += 2)
         post.setHeader(headers.get(i), headers.get(i + 1));

      HttpResponse rsp = null;
      try
      {
         rsp = Web.getHttpClient().execute(post);
         String body = rsp.getEntity() == null ? null : EntityUtils.toString(rsp.getEntity(), StandardCharsets.UTF_8);
         return new Result(rsp.getStatusLine().getStatusCode(), body);
      }
      catch (Exception ex)
      {
         log.warn("Elasticsearch request failed: " + url, ex);
         return new Result(500, ex.getMessage());
      }
      finally
      {
         if (rsp != null)
            EntityUtils.consumeQuietly(rsp.getEntity()); // returns the connection to the pool
      }
   }
}
