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

import java.util.HashSet;
import java.util.Set;

import org.apache.activemq.artemis.api.core.ActiveMQAddressFullException;
import org.apache.activemq.artemis.api.core.ActiveMQException;
import org.apache.activemq.artemis.api.core.Message;
import org.apache.activemq.artemis.api.core.QueueConfiguration;
import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.api.core.client.ClientConsumer;
import org.apache.activemq.artemis.api.core.client.ClientMessage;
import org.apache.activemq.artemis.api.core.client.ClientProducer;
import org.apache.activemq.artemis.api.core.client.ClientSession;
import org.apache.activemq.artemis.api.core.client.ClientSessionFactory;
import org.apache.activemq.artemis.api.core.client.ServerLocator;
import org.apache.activemq.artemis.core.filter.Filter;
import org.apache.activemq.artemis.core.filter.impl.FilterImpl;
import org.apache.activemq.artemis.core.postoffice.Binding;
import org.apache.activemq.artemis.core.postoffice.RoutingStatus;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.MessageReference;
import org.apache.activemq.artemis.core.server.Queue;
import org.apache.activemq.artemis.core.server.ServerConsumer;
import org.apache.activemq.artemis.core.server.impl.AckReason;
import org.apache.activemq.artemis.core.server.plugin.ActiveMQServerPlugin;
import org.apache.activemq.artemis.core.settings.impl.AddressFullMessagePolicy;
import org.apache.activemq.artemis.core.settings.impl.AddressSettings;
import org.apache.activemq.artemis.core.transaction.Transaction;
import org.apache.activemq.artemis.tests.util.ActiveMQTestBase;
import org.apache.activemq.artemis.tests.util.Wait;
import org.apache.activemq.artemis.utils.collections.LinkedListIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Management operations over a whole queue, with the messages in memory and in page files.
 */
public class QueueOperationPagingTest extends ActiveMQTestBase {

   private static final SimpleString SOURCE = SimpleString.of("source");
   private static final SimpleString TARGET = SimpleString.of("target");
   private static final int MESSAGES = 250;
   private static final int TARGET_LIMIT = 100;

   private ActiveMQServer server;

   @BeforeEach
   @Override
   public void setUp() throws Exception {
      super.setUp();
      server = createServer(true, true);
      server.getAddressSettingsRepository().addMatch(SOURCE.toString(), pagingSettings());
      server.getAddressSettingsRepository().addMatch(TARGET.toString(), new AddressSettings().setMaxSizeMessages(TARGET_LIMIT).setAddressFullMessagePolicy(AddressFullMessagePolicy.FAIL));
      server.start();
      server.createQueue(QueueConfiguration.of(TARGET).setRoutingType(RoutingType.ANYCAST));
   }

   private static AddressSettings pagingSettings() {
      return new AddressSettings().setPageSizeBytes(20 * 1024).setMaxSizeBytes(-1).setAddressFullMessagePolicy(AddressFullMessagePolicy.PAGE).setRedeliveryDelay(60_000);
   }

   private Queue createSource(boolean paged) throws Exception {
      return createSource(paged, QueueConfiguration.of(SOURCE).setRoutingType(RoutingType.ANYCAST));
   }

   private Queue createSource(boolean paged, QueueConfiguration configuration) throws Exception {
      if (paged) {
         server.getAddressSettingsRepository().addMatch(SOURCE.toString(), pagingSettings().setMaxSizeBytes(50 * 1024).setMaxReadPageBytes(10 * 1024));
      }
      return server.createQueue(configuration);
   }

   private void send(long scheduledTime) throws Exception {
      ServerLocator locator = createInVMNonHALocator();
      ClientSessionFactory factory = createSessionFactory(locator);
      try (ClientSession session = factory.createSession(false, false); ClientProducer producer = session.createProducer(SOURCE)) {
         for (int i = 0; i < MESSAGES; i++) {
            ClientMessage message = session.createMessage(true);
            message.putIntProperty("i", i);
            if (scheduledTime > 0) {
               message.putLongProperty(Message.HDR_SCHEDULED_DELIVERY_TIME, scheduledTime);
            }
            message.getBodyBuffer().writeBytes(new byte[1000]);
            producer.send(message);
         }
         session.commit();
      }
   }

   private void consumeAll(SimpleString queueName, int expected, Set<Integer> received) throws Exception {
      ServerLocator locator = createInVMNonHALocator();
      ClientSessionFactory factory = createSessionFactory(locator);
      try (ClientSession session = factory.createSession(false, false); ClientConsumer consumer = session.createConsumer(queueName)) {
         session.start();
         for (int i = 0; i < expected; i++) {
            ClientMessage message = consumer.receive(5000);
            assertNotNull(message, "received only " + i + " of " + expected);
            assertTrue(received.add(message.getIntProperty("i")), "received twice");
            message.acknowledge();
            if (i % 10 == 0) {
               session.commit();
            }
         }
         assertNull(consumer.receiveImmediate());
         session.commit();
      }
      Queue queue = server.locateQueue(queueName);
      Wait.assertEquals(0L, queue::getMessageCount, 5000, 10);
      assertEquals(0, queue.getDeliveringCount());
   }

   /**
    * No message is lost, and the ones which were not moved are delivered without a restart.
    */
   private void assertFailedMove(Queue source, int expectedMoved) throws Exception {
      Queue target = server.locateQueue(TARGET);

      Wait.assertEquals(0, source::getDeliveringCount, 5000, 10);
      Wait.assertEquals((long) MESSAGES - expectedMoved, source::getMessageCount, 5000, 10);
      Wait.assertEquals((long) expectedMoved, target::getMessageCount, 5000, 10);

      Set<Integer> received = new HashSet<>();
      consumeAll(SOURCE, MESSAGES - expectedMoved, received);
      consumeAll(TARGET, expectedMoved, received);
      assertEquals(MESSAGES, received.size());
   }

   private void expire(boolean withExpiryAddress) throws Exception {
      Queue source = createSource(true);
      if (withExpiryAddress) {
         server.getAddressSettingsRepository().addMatch(TARGET.toString(), new AddressSettings());
         server.getAddressSettingsRepository().addMatch(SOURCE.toString(), server.getAddressSettingsRepository().getMatch(SOURCE.toString()).setExpiryAddress(TARGET));
      }
      send(0);
      assertTrue(source.getPagingStore().isPaging());
      Queue target = server.locateQueue(TARGET);

      assertEquals(50, source.expireReferences(FilterImpl.createFilter("i >= 200")));

      Wait.assertEquals(MESSAGES - 50L, source::getMessageCount, 5000, 10);
      Wait.assertEquals(0, source::getDeliveringCount, 5000, 10);
      assertEquals(50, source.getMessagesExpired());
      Wait.assertEquals(withExpiryAddress ? 50L : 0L, target::getMessageCount, 5000, 10);

      Set<Integer> received = new HashSet<>();
      consumeAll(SOURCE, MESSAGES - 50, received);
      assertTrue(received.stream().allMatch(i -> i < 200));
      if (withExpiryAddress) {
         consumeAll(TARGET, 50, received);
         assertEquals(MESSAGES, received.size());
      }
   }

   @Test
   public void testExpireWithFilterFromPages() throws Exception {
      expire(false);
   }

   @Test
   public void testExpireWithFilterFromPagesToExpiryAddress() throws Exception {
      expire(true);
   }

   @Test
   public void testExpireAllFromPages() throws Exception {
      Queue source = createSource(true);
      send(0);
      assertTrue(source.getPagingStore().isPaging());

      assertEquals(MESSAGES, source.expireReferences((Filter) null));

      Wait.assertEquals(0L, source::getMessageCount, 5000, 10);
      Wait.assertEquals(0, source::getDeliveringCount, 5000, 10);
      Wait.assertFalse(() -> source.getPagingStore().isPaging(), 5000, 10);
   }

   @Test
   public void testExpireByIDFromPages() throws Exception {
      Queue source = createSource(true);
      send(0);
      assertTrue(source.getPagingStore().isPaging());

      long messageID = -1;
      try (LinkedListIterator<MessageReference> iterator = source.browserIterator()) {
         while (iterator.hasNext()) {
            messageID = iterator.next().getMessageID();
         }
      }

      assertTrue(source.expireReference(messageID));
      assertFalse(source.expireReference(messageID));

      Wait.assertEquals(MESSAGES - 1L, source::getMessageCount, 5000, 10);
      Set<Integer> received = new HashSet<>();
      consumeAll(SOURCE, MESSAGES - 1, received);
      assertFalse(received.contains(MESSAGES - 1));
   }

   @Test
   public void testFailedMoveFromMemory() throws Exception {
      Queue source = createSource(false);
      send(0);

      assertThrows(ActiveMQAddressFullException.class, () -> source.moveReferences(1000, null, TARGET, false, null));

      assertFailedMove(source, 0);
   }

   @Test
   public void testFailedMoveFromPages() throws Exception {
      Queue source = createSource(true);
      send(0);
      assertTrue(source.getPagingStore().isPaging());
      Wait.assertTrue(() -> source.getPagingStore().getNumberOfPages() > 5, 5000, 10);

      assertThrows(ActiveMQAddressFullException.class, () -> source.moveReferences(1000, null, TARGET, false, null));

      // what was in memory is committed before the pages are read
      long moved = server.locateQueue(TARGET).getMessageCount();
      assertTrue(moved < TARGET_LIMIT, "nothing to roll back");
      assertFailedMove(source, (int) moved);
   }

   @Test
   public void testFailedMoveOfScheduledMessages() throws Exception {
      Queue source = createSource(false);
      send(System.currentTimeMillis() + 600_000);
      assertEquals(MESSAGES, source.getScheduledCount());

      assertThrows(ActiveMQAddressFullException.class, () -> source.moveReferences(1000, null, TARGET, false, null));

      Wait.assertEquals(MESSAGES, source::getScheduledCount, 5000, 10);
      source.deliverScheduledMessages();
      assertFailedMove(source, 0);
   }

   @Test
   public void testFailedMoveFromNonDestructiveQueue() throws Exception {
      Queue source = createSource(false, QueueConfiguration.of(SOURCE).setRoutingType(RoutingType.ANYCAST).setNonDestructive(true));
      send(0);

      assertThrows(ActiveMQAddressFullException.class, () -> source.moveReferences(1000, null, TARGET, false, null));

      Wait.assertEquals((long) MESSAGES, source::getMessageCount, 5000, 10);
      Wait.assertEquals(0, source::getDeliveringCount, 5000, 10);
   }

   @Test
   public void testFailedMoveFromPurgeOnNoConsumersQueue() throws Exception {
      Queue source = createSource(false, QueueConfiguration.of(SOURCE).setRoutingType(RoutingType.ANYCAST).setPurgeOnNoConsumers(true));
      ServerLocator locator = createInVMNonHALocator();
      ClientSessionFactory factory = createSessionFactory(locator);
      source.pause();
      try (ClientSession session = factory.createSession(); ClientConsumer consumer = session.createConsumer(SOURCE)) {
         send(0);
         assertThrows(ActiveMQAddressFullException.class, () -> source.moveReferences(1000, null, TARGET, false, null));
         Wait.assertEquals(0, source::getDeliveringCount, 5000, 10);
         Wait.assertEquals((long) MESSAGES, source::getMessageCount, 5000, 10);
      }
   }

   /**
    * The plugin is called after the message was acknowledged on the source queue.
    */
   private void failInPlugin(boolean paged) throws Exception {
      server.registerBrokerPlugin(new ActiveMQServerPlugin() {
         int moved;

         @Override
         public void messageMoved(Transaction tx,
                                  MessageReference ref,
                                  AckReason reason,
                                  SimpleString destAddress,
                                  Long destQueueID,
                                  ServerConsumer consumer,
                                  Message newMessage,
                                  RoutingStatus result) throws ActiveMQException {
            if (++moved == TARGET_LIMIT - 1) {
               throw new ActiveMQException("failed by the test");
            }
         }
      });
      Queue source = createSource(paged);
      send(0);

      assertThrows(ActiveMQException.class, () -> source.moveReferences(1000, null, TARGET, false, (Binding) null));

      assertFailedMove(source, (int) server.locateQueue(TARGET).getMessageCount());
   }

   @Test
   public void testMoveFailedAfterAckFromMemory() throws Exception {
      failInPlugin(false);
   }

   @Test
   public void testMoveFailedAfterAckFromPages() throws Exception {
      failInPlugin(true);
   }
}
