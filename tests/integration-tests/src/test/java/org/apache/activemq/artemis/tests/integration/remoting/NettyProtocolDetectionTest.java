/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.artemis.tests.integration.remoting;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import org.apache.activemq.artemis.api.core.TransportConfiguration;
import org.apache.activemq.artemis.api.core.client.ClientSessionFactory;
import org.apache.activemq.artemis.api.core.client.ServerLocator;
import org.apache.activemq.artemis.core.config.Configuration;
import org.apache.activemq.artemis.core.remoting.impl.netty.TransportConstants;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.tests.util.ActiveMQTestBase;
import org.apache.activemq.artemis.utils.Wait;
import org.junit.jupiter.api.Test;

/**
 * Verifies that connections which fail protocol detection on a Netty acceptor are closed.
 */
public class NettyProtocolDetectionTest extends ActiveMQTestBase {

   private static final int READ_TIMEOUT_MILLIS = 5000;

   private ActiveMQServer server;

   private void startServer(Map<String, Object> acceptorParams) throws Exception {
      Configuration conf = createDefaultNettyConfig().clearAcceptorConfigurations().addAcceptorConfiguration(new TransportConfiguration(NETTY_ACCEPTOR_FACTORY, acceptorParams));
      server = createServer(false, conf);
      server.start();
   }

   private static Socket connect() throws Exception {
      Socket socket = new Socket(TransportConstants.DEFAULT_HOST, TransportConstants.DEFAULT_PORT);
      socket.setSoTimeout(READ_TIMEOUT_MILLIS);
      return socket;
   }

   private static void send(Socket socket, String data) throws Exception {
      OutputStream out = socket.getOutputStream();
      out.write(data.getBytes(StandardCharsets.US_ASCII));
      out.flush();
   }

   /**
    * A client using a protocol the acceptor isn't configured for must be disconnected.
    */
   @Test
   public void testUnsupportedProtocolConnectionIsClosed() throws Exception {
      Map<String, Object> params = new HashMap<>();
      params.put(TransportConstants.PROTOCOLS_PROP_NAME, "AMQP");
      startServer(params);

      try (Socket socket = connect()) {
         // CORE handshake, which this acceptor doesn't accept
         send(socket, "ARTEMIS-1234567890");

         // throws SocketTimeoutException if the broker keeps the connection open
         assertEquals(-1, socket.getInputStream().read(), "Connection should be closed by the broker");
      }

      Wait.assertEquals(0, () -> server.getRemotingService().getConnections().size(), 5000);
      assertEquals(0, server.getRemotingService().getTotalConnectionCount());
   }

   /**
    * A PROXY Protocol header sent to an acceptor without proxyProtocolEnabled must close the connection without
    * proceeding with protocol detection (which would fall back to CORE and create a connection).
    */
   @Test
   public void testProxyProtocolViolationDoesNotCreateConnection() throws Exception {
      startServer(new HashMap<>());

      try (Socket socket = connect()) {
         send(socket, "PROXY TCP4 192.0.2.1 192.0.2.2 12345 61616\r\n");

         assertEquals(-1, socket.getInputStream().read(), "Connection should be closed by the broker");
      }

      // A full CORE session factory handshake completes long after the rejected connection was processed, so any
      // connection wrongly created for it would already be counted.
      ServerLocator locator = createNettyNonHALocator();
      ClientSessionFactory sf = createSessionFactory(locator);
      assertEquals(1, server.getRemotingService().getTotalConnectionCount());
      sf.close();
   }
}
