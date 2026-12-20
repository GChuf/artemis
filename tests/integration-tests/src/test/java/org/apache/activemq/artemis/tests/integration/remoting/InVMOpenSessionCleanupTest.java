/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.artemis.tests.integration.remoting;

import org.apache.activemq.artemis.api.core.QueueConfiguration;
import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.client.ClientConsumer;
import org.apache.activemq.artemis.api.core.client.ClientSession;
import org.apache.activemq.artemis.api.core.client.ClientSessionFactory;
import org.apache.activemq.artemis.core.client.impl.ClientSessionInternal;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.tests.util.ActiveMQTestBase;
import org.apache.activemq.artemis.tests.util.Wait;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * If an InVM client goes away without closing its session, the server must close the session together with the
 * connection. InVM connections have no TTL, so a session left behind would never be cleaned up. These tests use a
 * non-HA locator with default settings.
 */
public class InVMOpenSessionCleanupTest extends ActiveMQTestBase {

   private ActiveMQServer server;

   @Override
   @BeforeEach
   public void setUp() throws Exception {
      super.setUp();
      server = createServer(false, false);
      server.start();
   }

   @Test
   public void testOpenSessionClosed() throws Exception {
      ClientSession session = createSessionFactory(createInVMNonHALocator()).createSession(false, true, true);

      assertEquals(1, server.getRemotingService().getConnectionCount());
      assertEquals(1, server.getSessions().size());

      closeTransport(session);

      Wait.assertEquals(0, () -> server.getRemotingService().getConnectionCount(), 5_000);
      Wait.assertEquals(0, () -> server.getSessions().size(), 5_000);
   }

   @Test
   public void testUnacknowledgedMessageRedelivered() throws Exception {
      ClientSessionFactory otherFactory = createSessionFactory(createInVMNonHALocator());
      ClientSession otherSession = otherFactory.createSession(false, true, true);
      otherSession.createQueue(QueueConfiguration.of(getName()).setRoutingType(RoutingType.ANYCAST));
      otherSession.createProducer(getName()).send(otherSession.createMessage(false));
      otherSession.start();

      ClientSession session = createSessionFactory(createInVMNonHALocator()).createSession(false, true, true);
      ClientConsumer consumer = session.createConsumer(getName());
      session.start();
      assertNotNull(consumer.receive(5_000));

      closeTransport(session);

      // the message was never acknowledged, so another client must be able to receive it
      ClientConsumer otherConsumer = otherSession.createConsumer(getName());
      assertNotNull(otherConsumer.receive(5_000), "message is still held by the session of the closed connection");
   }

   /**
    * Close only the transport, so the session is still open on the server when the connection goes away.
    */
   private static void closeTransport(ClientSession session) {
      ((ClientSessionInternal) session).getConnection().getTransportConnection().close();
   }
}
