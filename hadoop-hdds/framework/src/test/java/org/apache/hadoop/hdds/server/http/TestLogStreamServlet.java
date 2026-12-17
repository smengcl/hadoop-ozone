/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hdds.server.http;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHORIZATION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.io.Writer;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import javax.servlet.ServletConfig;
import javax.servlet.ServletContext;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.security.authorize.AccessControlList;
import org.apache.log4j.Logger;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for {@link LogStreamServlet}.
 */
public class TestLogStreamServlet {

  private static final Logger LOG = Logger.getLogger(TestLogStreamServlet.class);

  private static LogStreamServlet createServlet() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(HADOOP_SECURITY_AUTHORIZATION, true);
    ServletContext context = mock(ServletContext.class);
    when(context.getAttribute(HttpServer2.CONF_CONTEXT_ATTRIBUTE)).thenReturn(conf);
    // HttpServer2 keeps the admin ACL under this attribute name
    when(context.getAttribute("admins.acl")).thenReturn(new AccessControlList("admin"));
    ServletConfig config = mock(ServletConfig.class);
    when(config.getServletContext()).thenReturn(context);
    LogStreamServlet servlet = new LogStreamServlet();
    servlet.init(config);
    return servlet;
  }

  private static int rootAppenderCount() {
    return Collections.list(Logger.getRootLogger().getAllAppenders()).size();
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = "user")
  public void testNonAdminGetsForbidden(String remoteUser) throws Exception {
    HttpServletRequest req = mock(HttpServletRequest.class);
    when(req.getRemoteUser()).thenReturn(remoteUser);
    HttpServletResponse resp = mock(HttpServletResponse.class);

    assertTimeoutPreemptively(Duration.ofSeconds(10), () -> createServlet().doGet(req, resp));

    verify(resp).sendError(eq(HttpServletResponse.SC_FORBIDDEN), anyString());
    verify(resp, never()).getWriter();
  }

  @Test
  public void testReturnsWhenWriterFails() throws Exception {
    HttpServletRequest req = mock(HttpServletRequest.class);
    when(req.getRemoteUser()).thenReturn("admin");
    HttpServletResponse resp = mock(HttpServletResponse.class);
    when(resp.getWriter()).thenReturn(new PrintWriter(new Writer() {
      @Override
      public void write(char[] buf, int off, int len) throws IOException {
        throw new IOException("closed");
      }

      @Override
      public void flush() throws IOException {
        throw new IOException("closed");
      }

      @Override
      public void close() {
      }
    }));
    int appenders = rootAppenderCount();

    assertTimeoutPreemptively(Duration.ofSeconds(10), () -> createServlet().doGet(req, resp));

    verify(resp, never()).sendError(eq(HttpServletResponse.SC_FORBIDDEN), anyString());
    assertThat(rootAppenderCount()).isEqualTo(appenders);
  }

  @Test
  public void testReturnsAfterClientDisconnects() throws Exception {
    HttpServer2 server = new HttpServer2.Builder()
        .setConf(new OzoneConfiguration())
        .setName("test")
        .addEndpoint(URI.create("http://localhost:0"))
        .build();
    server.addServlet("logstream", "/logstream", LogStreamServlet.class);
    server.start();
    try {
      int appenders = rootAppenderCount();
      try (Socket socket = new Socket("localhost", server.getConnectorAddress(0).getPort())) {
        socket.setSoTimeout(10_000);
        OutputStream out = socket.getOutputStream();
        out.write("GET /logstream HTTP/1.1\r\nHost: localhost\r\n\r\n".getBytes(StandardCharsets.UTF_8));
        out.flush();
        BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        GenericTestUtils.waitFor(() -> rootAppenderCount() == appenders + 1, 100, 10_000);
        LOG.info("first line");
        assertThat(in.readLine()).isEqualTo("HTTP/1.1 200 OK");
      }

      GenericTestUtils.waitFor(() -> {
        LOG.info("after disconnect");
        return rootAppenderCount() == appenders;
      }, 100, 30_000);
    } finally {
      server.stop();
    }
  }
}
