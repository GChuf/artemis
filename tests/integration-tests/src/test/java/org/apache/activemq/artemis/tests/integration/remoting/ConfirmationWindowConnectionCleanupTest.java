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

import org.apache.activemq.artemis.api.core.client.ClientSession;
import org.apache.activemq.artemis.api.core.client.ClientSessionFactory;
import org.apache.activemq.artemis.api.core.client.ServerLocator;
import org.apache.activemq.artemis.core.client.impl.ClientSessionInternal;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.tests.util.ActiveMQTestBase;
import org.apache.activemq.artemis.tests.util.Wait;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A connection using a confirmation window must be removed from the server as soon as it is gone, even if its session
 * was still open. Sessions cannot be reattached, so there is no reason to keep it until the connection TTL expires,
 * which never happens for InVM connections.
 */
public class ConfirmationWindowConnectionCleanupTest extends ActiveMQTestBase {

   @Test
   public void testConnectionRemovedInVM() throws Exception {
      testConnectionRemoved(false);
   }

   @Test
   public void testConnectionRemovedNetty() throws Exception {
      testConnectionRemoved(true);
   }

   private void testConnectionRemoved(boolean netty) throws Exception {
      ActiveMQServer server = createServer(false, netty);
      server.start();

      ServerLocator locator = createFactory(netty).setConfirmationWindowSize(1024 * 1024).setReconnectAttempts(0);
      ClientSessionFactory factory = createSessionFactory(locator);
      ClientSession session = factory.createSession(false, true, true);

      assertEquals(1, server.getRemotingService().getConnectionCount());
      assertEquals(1, server.getSessions().size());

      // close only the transport, so the session is still open on the server at this point
      ((ClientSessionInternal) session).getConnection().getTransportConnection().close();

      Wait.assertEquals(0, () -> server.getRemotingService().getConnectionCount(), 5_000);
      Wait.assertEquals(0, () -> server.getSessions().size(), 5_000);
   }
}
