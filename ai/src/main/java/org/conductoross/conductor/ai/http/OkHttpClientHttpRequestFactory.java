/*
 * Copyright 2025 Conductor Authors.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package org.conductoross.conductor.ai.http;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.Set;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.StreamingHttpOutputMessage;
import org.springframework.http.client.AbstractStreamingClientHttpRequest;
import org.springframework.http.client.ClientHttpRequest;
import org.springframework.http.client.ClientHttpRequestFactory;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;
import okio.BufferedSink;

/**
 * {@link ClientHttpRequestFactory} backed by a shared {@link OkHttpClient}.
 *
 * <p>Spring Framework 7 removed its own {@code OkHttp3ClientHttpRequestFactory}. The AI providers
 * hand a shared, pre-configured {@link OkHttpClient} (connection pool, dispatcher, interceptors,
 * proxy/TLS settings) to Spring AI's {@code RestClient}s, so this adapter keeps that client in use
 * rather than silently switching to a different HTTP stack. It is a port of the removed Spring
 * classes (Apache License 2.0, Copyright 2002-present the original author or authors) written
 * against the public OkHttp 4.x API.
 */
public class OkHttpClientHttpRequestFactory implements ClientHttpRequestFactory {

    /** Methods for which OkHttp refuses a {@code null} body. */
    private static final Set<String> METHODS_REQUIRING_BODY =
            Set.of("POST", "PUT", "PATCH", "PROPPATCH", "REPORT");

    private final OkHttpClient client;

    public OkHttpClientHttpRequestFactory(OkHttpClient client) {
        Assert.notNull(client, "OkHttpClient must not be null");
        this.client = client;
    }

    @Override
    public ClientHttpRequest createRequest(URI uri, HttpMethod httpMethod) {
        return new OkHttpClientHttpRequest(client, uri, httpMethod);
    }

    private static final class OkHttpClientHttpRequest extends AbstractStreamingClientHttpRequest {

        private final OkHttpClient client;
        private final URI uri;
        private final HttpMethod method;

        private OkHttpClientHttpRequest(OkHttpClient client, URI uri, HttpMethod method) {
            this.client = client;
            this.uri = uri;
            this.method = method;
        }

        @Override
        public HttpMethod getMethod() {
            return method;
        }

        @Override
        public URI getURI() {
            return uri;
        }

        @Override
        protected ClientHttpResponse executeInternal(
                HttpHeaders headers, StreamingHttpOutputMessage.Body body) throws IOException {
            RequestBody requestBody;
            if (body != null) {
                requestBody = new BodyRequestBody(headers, body);
            } else if (METHODS_REQUIRING_BODY.contains(method.name())) {
                String contentType = headers.getFirst(HttpHeaders.CONTENT_TYPE);
                requestBody =
                        RequestBody.create(
                                new byte[0],
                                contentType != null ? MediaType.parse(contentType) : null);
            } else {
                requestBody = null;
            }
            Request.Builder builder = new Request.Builder().url(uri.toURL());
            builder.method(method.name(), requestBody);
            headers.forEach(
                    (name, values) -> {
                        for (String value : values) {
                            builder.addHeader(name, value != null ? value : "");
                        }
                    });
            return new OkHttpClientHttpResponse(client.newCall(builder.build()).execute());
        }
    }

    private static final class BodyRequestBody extends RequestBody {

        private final HttpHeaders headers;
        private final StreamingHttpOutputMessage.Body body;

        private BodyRequestBody(HttpHeaders headers, StreamingHttpOutputMessage.Body body) {
            this.headers = headers;
            this.body = body;
        }

        @Override
        public long contentLength() {
            return headers.getContentLength();
        }

        @Override
        public MediaType contentType() {
            String contentType = headers.getFirst(HttpHeaders.CONTENT_TYPE);
            return StringUtils.hasText(contentType) ? MediaType.parse(contentType) : null;
        }

        @Override
        public void writeTo(BufferedSink sink) throws IOException {
            body.writeTo(sink.outputStream());
        }

        @Override
        public boolean isOneShot() {
            return !body.repeatable();
        }
    }

    private static final class OkHttpClientHttpResponse implements ClientHttpResponse {

        private final Response response;
        private volatile HttpHeaders headers;

        private OkHttpClientHttpResponse(Response response) {
            Assert.notNull(response, "Response must not be null");
            this.response = response;
        }

        @Override
        public HttpStatusCode getStatusCode() {
            return HttpStatusCode.valueOf(response.code());
        }

        @Override
        public String getStatusText() {
            return response.message();
        }

        @Override
        public InputStream getBody() {
            ResponseBody body = response.body();
            return body != null ? body.byteStream() : InputStream.nullInputStream();
        }

        @Override
        public HttpHeaders getHeaders() {
            HttpHeaders result = headers;
            if (result == null) {
                result = new HttpHeaders();
                for (String name : response.headers().names()) {
                    for (String value : response.headers(name)) {
                        result.add(name, value);
                    }
                }
                headers = result;
            }
            return result;
        }

        @Override
        public void close() {
            ResponseBody body = response.body();
            if (body != null) {
                body.close();
            }
        }
    }
}
