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
package org.apache.activemq.artemis.tests.integration.paging;

import org.apache.activemq.artemis.api.core.QueueConfiguration;
import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.api.core.client.ClientConsumer;
import org.apache.activemq.artemis.api.core.client.ClientMessage;
import org.apache.activemq.artemis.api.core.client.ClientProducer;
import org.apache.activemq.artemis.api.core.client.ClientSession;
import org.apache.activemq.artemis.api.core.client.ClientSessionFactory;
import org.apache.activemq.artemis.api.core.client.ServerLocator;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.Queue;
import org.apache.activemq.artemis.core.settings.impl.AddressSettings;
import org.apache.activemq.artemis.tests.util.ActiveMQTestBase;
import org.apache.activemq.artemis.tests.util.Wait;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Moving a large message creates a copy with its own file. That file must be deleted once the copy is consumed,
 * whether or not the source and the target queue are paging.
 */
public class PagedLargeMessageMoveTest extends ActiveMQTestBase {

   private static final SimpleString SOURCE = SimpleString.of("source");

   private static final SimpleString TARGET = SimpleString.of("target");

   private static final int NUMBER_OF_MESSAGES = 5;

   private static final int LARGE_SIZE = 150 * 1024;

   private ActiveMQServer server;

   private ClientSession session;

   private Queue source;

   private Queue target;

   @Override
   @BeforeEach
   public void setUp() throws Exception {
      super.setUp();

      server = createServer(true, true);
      server.getAddressSettingsRepository().addMatch(SOURCE.toString(), new AddressSettings().setDeadLetterAddress(TARGET));
      server.start();

      source = server.createQueue(QueueConfiguration.of(SOURCE).setRoutingType(RoutingType.ANYCAST));
      target = server.createQueue(QueueConfiguration.of(TARGET).setRoutingType(RoutingType.ANYCAST));
      source.getPagingStore().startPaging();

      ServerLocator locator = createInVMNonHALocator();
      ClientSessionFactory sessionFactory = createSessionFactory(locator);
      session = addClientSession(sessionFactory.createSession(false, true, true));
   }

   @Test
   public void testMoveToQueueNotPaging() throws Exception {
      sendLargeMessages();
      assertEquals(NUMBER_OF_MESSAGES, source.moveReferences(null, TARGET, null));
      assertFalse(target.getPagingStore().isPaging());
      consumeFromTarget();
   }

   @Test
   public void testMoveToQueuePaging() throws Exception {
      target.getPagingStore().startPaging();
      sendLargeMessages();
      assertEquals(NUMBER_OF_MESSAGES, source.moveReferences(null, TARGET, null));
      assertTrue(target.getPagingStore().isPaging());
      consumeFromTarget();
   }

   @Test
   public void testSendToDeadLetterAddressNotPaging() throws Exception {
      sendLargeMessages();
      assertEquals(NUMBER_OF_MESSAGES, source.sendMessagesToDeadLetterAddress(null));
      consumeFromTarget();
   }

   /**
    * The moved messages are still complete when loaded from the journal.
    */
   @Test
   public void testMoveAndRestart() throws Exception {
      sendLargeMessages();
      assertEquals(NUMBER_OF_MESSAGES, source.moveReferences(null, TARGET, null));

      server.stop();
      server.start();
      target = server.locateQueue(TARGET);
      source = server.locateQueue(SOURCE);

      ServerLocator locator = createInVMNonHALocator();
      session = addClientSession(createSessionFactory(locator).createSession(false, true, true));
      consumeFromTarget();
   }

   private void sendLargeMessages() throws Exception {
      ClientProducer producer = session.createProducer(SOURCE);
      for (int i = 0; i < NUMBER_OF_MESSAGES; i++) {
         ClientMessage message = session.createMessage(true);
         message.setBodyInputStream(createFakeLargeStream(LARGE_SIZE));
         producer.send(message);
      }
      Wait.assertEquals((long) NUMBER_OF_MESSAGES, source::getMessageCount, 5000, 10);
   }

   private void consumeFromTarget() throws Exception {
      session.start();
      try (ClientConsumer consumer = session.createConsumer(TARGET)) {
         for (int i = 0; i < NUMBER_OF_MESSAGES; i++) {
            ClientMessage message = consumer.receive(5000);
            assertNotNull(message);
            assertEquals(LARGE_SIZE, message.getBodySize());
            for (int b = 0; b < LARGE_SIZE; b++) {
               assertEquals(getSamplebyte(b), message.getBodyBuffer().readByte());
            }
            message.acknowledge();
         }
      }
      session.commit();

      Wait.assertEquals(0L, source::getMessageCount, 5000, 10);
      Wait.assertEquals(0L, target::getMessageCount, 5000, 10);
      validateNoFilesOnLargeDir();
   }
}
