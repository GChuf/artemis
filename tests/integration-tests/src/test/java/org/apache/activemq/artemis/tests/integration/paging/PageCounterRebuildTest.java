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

import javax.jms.Connection;
import javax.jms.ConnectionFactory;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Session;
import javax.jms.TextMessage;
import java.lang.invoke.MethodHandles;
import java.lang.management.ManagementFactory;
import java.util.HashSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import org.apache.activemq.artemis.api.core.QueueConfiguration;
import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.api.core.client.ClientConsumer;
import org.apache.activemq.artemis.api.core.client.ClientMessage;
import org.apache.activemq.artemis.api.core.client.ClientProducer;
import org.apache.activemq.artemis.api.core.client.ClientSession;
import org.apache.activemq.artemis.api.core.client.ClientSessionFactory;
import org.apache.activemq.artemis.api.core.client.ServerLocator;
import org.apache.activemq.artemis.core.config.Configuration;
import org.apache.activemq.artemis.core.paging.PagingManager;
import org.apache.activemq.artemis.core.paging.PagingStore;
import org.apache.activemq.artemis.core.paging.cursor.impl.PageSubscriptionCounterImpl;
import org.apache.activemq.artemis.core.paging.impl.Page;
import org.apache.activemq.artemis.core.paging.impl.PageTransactionInfoImpl;
import org.apache.activemq.artemis.core.paging.impl.PagingStoreFactoryNIO;
import org.apache.activemq.artemis.core.paging.impl.PagingStoreImpl;
import org.apache.activemq.artemis.core.paging.cursor.impl.PageSubscriptionCounterImplAccessor;
import org.apache.activemq.artemis.core.persistence.StorageManager;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.Queue;
import org.apache.activemq.artemis.core.server.impl.ActiveMQServerImpl;
import org.apache.activemq.artemis.core.server.impl.AddressInfo;
import org.apache.activemq.artemis.core.settings.impl.AddressSettings;
import org.apache.activemq.artemis.spi.core.security.ActiveMQSecurityManagerImpl;
import org.apache.activemq.artemis.tests.util.ActiveMQTestBase;
import org.apache.activemq.artemis.tests.util.CFUtil;
import org.apache.activemq.artemis.tests.util.Wait;
import org.apache.activemq.artemis.utils.ReusableLatch;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PageCounterRebuildTest extends ActiveMQTestBase {

   private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

   @Test
   public void testUnitSize() throws Exception {
      AtomicInteger errors = new AtomicInteger(0);

      StorageManager mockStorage = Mockito.mock(StorageManager.class);

      PageSubscriptionCounterImpl nonPersistentPagingCounter = new PageSubscriptionCounterImpl(mockStorage, -1);

      final int THREADS = 33;
      final int ADD_VALUE = 7;
      final int SIZE_VALUE = 17;
      final int REPEAT = 777;

      ExecutorService executorService = Executors.newFixedThreadPool(THREADS);
      runAfter(executorService::shutdownNow);

      CyclicBarrier startFlag = new CyclicBarrier(THREADS);

      ReusableLatch latch = new ReusableLatch(THREADS);

      for (int j = 0; j < THREADS; j++) {
         executorService.execute(() -> {
            try {
               startFlag.await(10, TimeUnit.SECONDS);
               for (int i = 0; i < REPEAT; i++) {
                  nonPersistentPagingCounter.increment(null, ADD_VALUE, SIZE_VALUE);
               }
            } catch (Throwable e) {
               logger.warn(e.getMessage(), e);
               errors.incrementAndGet();
            } finally {
               latch.countDown();
            }
         });
      }

      assertTrue(latch.await(10, TimeUnit.SECONDS));

      assertEquals(ADD_VALUE * THREADS * REPEAT, nonPersistentPagingCounter.getValue());
      assertEquals(SIZE_VALUE * THREADS * REPEAT, nonPersistentPagingCounter.getPersistentSize());


      latch.setCount(THREADS);

      for (int j = 0; j < THREADS; j++) {
         executorService.execute(() -> {
            try {
               startFlag.await(10, TimeUnit.SECONDS);
               for (int i = 0; i < REPEAT; i++) {
                  nonPersistentPagingCounter.increment(null, -ADD_VALUE, -SIZE_VALUE);
               }
            } catch (Throwable e) {
               logger.warn(e.getMessage(), e);
               errors.incrementAndGet();
            } finally {
               latch.countDown();
            }
         });
      }

      assertTrue(latch.await(10, TimeUnit.SECONDS));

      assertEquals(0L, nonPersistentPagingCounter.getValue());
      assertEquals(0L, nonPersistentPagingCounter.getPersistentSize());
      assertEquals(0, errors.get());
   }

   @Test
   public void testResetSubscriptionCounter() throws Exception {
      StorageManager mockStorage = Mockito.mock(StorageManager.class);

      PageSubscriptionCounterImpl nonPersistentPagingCounter = new PageSubscriptionCounterImpl(mockStorage, 33);

      AtomicInteger called = new AtomicInteger(0);

      AtomicLong generate = new AtomicLong(1);

      Mockito.doAnswer((Answer<Long>) invocationOnMock -> generate.incrementAndGet()).when(mockStorage).generateID();

      Mockito.doAnswer((Answer<Void>) invocationOnMock -> {
         called.incrementAndGet();

         return null;
      }).when(mockStorage).commit(Mockito.anyLong());

      PageSubscriptionCounterImplAccessor.reset(nonPersistentPagingCounter);

      assertEquals(1, called.get());
   }

   @Test
   public void testRebuildCounter() throws Exception {
      ActiveMQServer server = createServer(true, true);
      AddressSettings defaultSetting = new AddressSettings().setPageSizeBytes(100 * 1024).setMaxReadPageMessages(1);
      server.getAddressSettingsRepository().addMatch("#", defaultSetting);
      server.start();

      String queueName = getName();
      String nonConsumedQueueName = getName() + "_nonConsumed";
      server.addAddressInfo(new AddressInfo(queueName).addRoutingType(RoutingType.MULTICAST));
      server.createQueue(QueueConfiguration.of(nonConsumedQueueName).setAddress(queueName).setRoutingType(RoutingType.MULTICAST));
      server.createQueue(QueueConfiguration.of(queueName).setRoutingType(RoutingType.MULTICAST));

      Queue serverQueue = server.locateQueue(queueName);
      Queue serverNonConsumedQueue = server.locateQueue(nonConsumedQueueName);

      assertNotNull(serverQueue);
      assertNotNull(serverNonConsumedQueue);

      serverQueue.getPagingStore().startPaging();

      final int THREADS = 4;
      final int TX_SEND = 2000;
      final int NON_TXT_SEND = 200;
      final int CONSUME_MESSAGES = 200;
      AtomicInteger errors = new AtomicInteger(0);

      ExecutorService executorService = Executors.newFixedThreadPool(THREADS);
      runAfter(executorService::shutdownNow);

      CyclicBarrier startFlag = new CyclicBarrier(THREADS);

      ReusableLatch latch = new ReusableLatch(THREADS);

      for (int i = 0; i < THREADS; i++) {
         final int threadNumber = i;
         executorService.execute(() -> {
            try {
               startFlag.await(10, TimeUnit.SECONDS);
               ConnectionFactory factory = CFUtil.createConnectionFactory("core", "tcp://localhost:61616");
               try (Connection connection = factory.createConnection();
                    Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                    Session txSession = connection.createSession(true, Session.AUTO_ACKNOWLEDGE)) {

                  logger.info("sending thread {}", threadNumber);

                  javax.jms.Topic jmsQueue = session.createTopic(queueName);
                  MessageProducer producerNonTX = session.createProducer(jmsQueue);
                  MessageProducer producerTX = txSession.createProducer(jmsQueue);

                  for (int message = 0; message < NON_TXT_SEND; message++) {
                     TextMessage txtMessage = session.createTextMessage("hello" + message);
                     txtMessage.setBooleanProperty("first", false);
                     producerNonTX.send(session.createTextMessage("hello" + message));
                  }
                  for (int message = 0; message < TX_SEND; message++) {
                     producerTX.send(session.createTextMessage("helloTX" + message));
                  }
                  txSession.commit();
               }

            } catch (Throwable e) {
               errors.incrementAndGet();
            } finally {
               latch.countDown();
            }
         });
      }

      // this should be fast on the CIs, but if you use a slow disk, it might take a few extra seconds.
      assertTrue(latch.await(1, TimeUnit.MINUTES));

      final int numberOfMessages = TX_SEND * THREADS + NON_TXT_SEND * THREADS;
      Wait.assertEquals(numberOfMessages, serverQueue::getMessageCount);

      ConnectionFactory factory = CFUtil.createConnectionFactory("core", "tcp://localhost:61616");
      try (Connection connection = factory.createConnection();
           Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)) {
         MessageConsumer consumer = session.createConsumer(session.createQueue(queueName + "::" + queueName));
         connection.start();
         for (int i = 0; i < CONSUME_MESSAGES; i++) {
            Message message = consumer.receive(5000);
            assertNotNull(message);
         }
      }

      Wait.assertEquals(numberOfMessages - CONSUME_MESSAGES, serverQueue::getMessageCount);
      Wait.assertEquals(numberOfMessages, serverNonConsumedQueue::getMessageCount);

      server.stop();
      server.start();

      serverQueue = server.locateQueue(queueName);
      serverNonConsumedQueue = server.locateQueue(nonConsumedQueueName);

      Wait.assertEquals(numberOfMessages - CONSUME_MESSAGES, serverQueue::getMessageCount);
      Wait.assertEquals(numberOfMessages, serverNonConsumedQueue::getMessageCount);

      serverQueue.getPageSubscription().getCounter().markRebuilding();
      serverNonConsumedQueue.getPageSubscription().getCounter().markRebuilding();

      // if though we are rebuilding, we are still returning based on the last recorded value until processing is finished
      assertEquals(8600, serverQueue.getMessageCount());
      assertEquals(8800, serverNonConsumedQueue.getMessageCount());

      serverQueue.getPageSubscription().getCounter().finishRebuild();

      serverNonConsumedQueue.getPageSubscription().getCounter().finishRebuild();

      assertEquals(0, serverQueue.getMessageCount()); // we artificially made it 0 by faking a rebuild
      assertEquals(0, serverNonConsumedQueue.getMessageCount()); // we artificially made it 0 by faking a rebuild

      server.stop();
      server.start();

      serverQueue = server.locateQueue(queueName);
      serverNonConsumedQueue = server.locateQueue(nonConsumedQueueName);

      // after a rebuild, the counter should be back to where it was
      Wait.assertEquals(numberOfMessages - CONSUME_MESSAGES, serverQueue::getMessageCount);
      Wait.assertEquals(numberOfMessages, serverNonConsumedQueue::getMessageCount);

      server.stop();
      server.start();

      serverQueue = server.locateQueue(queueName);
      serverNonConsumedQueue = server.locateQueue(nonConsumedQueueName);

      assertNotNull(serverQueue);
      assertNotNull(serverNonConsumedQueue);

      Wait.assertEquals(numberOfMessages - CONSUME_MESSAGES, serverQueue::getMessageCount);
      Wait.assertEquals(numberOfMessages, serverNonConsumedQueue::getMessageCount);

      server.stop();
      // restarting the server to issue a rebuild on the counters
      server.start();

      logger.info("Consuming messages");
      factory = CFUtil.createConnectionFactory("core", "tcp://localhost:61616");
      try (Connection connection = factory.createConnection();
           Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)) {
         MessageConsumer consumer = session.createConsumer(session.createQueue(queueName + "::" + queueName));
         connection.start();
         for (int i = 0; i < numberOfMessages - CONSUME_MESSAGES; i++) {
            Message message = consumer.receive(5000);
            assertNotNull(message);
            if (i % 100 == 0) {
               logger.info("Received {} messages", i);
            }
         }
         assertNull(consumer.receiveNoWait());
         consumer.close();

         consumer = session.createConsumer(session.createQueue(queueName + "::" + nonConsumedQueueName));
         connection.start();
         for (int i = 0; i < numberOfMessages; i++) {
            Message message = consumer.receive(5000);
            assertNotNull(message);
         }
         assertNull(consumer.receiveNoWait());
         consumer.close();
      }

      serverQueue = server.locateQueue(queueName);
      serverNonConsumedQueue = server.locateQueue(nonConsumedQueueName);

      Wait.assertEquals(0L, serverQueue::getMessageCount, 1000, 100);
      Wait.assertEquals(0L, serverNonConsumedQueue::getMessageCount, 1000, 100);
   }

   // ARTEMIS-6398 - Netty's LongObjectHashMap exhibited O(n^2) behavior with sparse key
   // distributions during rebuildCounters, causing 20+ minute broker startups.
   /**
    * The rebuild reads the pages to find out which page transactions are still in use. The message of an open
    * transaction may not be on the page yet at that point, and the transaction must still not be discarded.
    */
   @Test
   public void testRebuildKeepsOpenTransaction() throws Exception {
      // messages stay in memory for this long before being written to the page
      final int pageSyncTimeout = (int) TimeUnit.SECONDS.toNanos(2);
      ActiveMQServer server = createServer(true, createDefaultConfig(0, true).setPageSyncTimeout(pageSyncTimeout));
      server.start();

      String queueName = getName();
      server.addAddressInfo(new AddressInfo(queueName).addRoutingType(RoutingType.ANYCAST));
      Queue serverQueue = server.createQueue(QueueConfiguration.of(queueName).setRoutingType(RoutingType.ANYCAST));
      serverQueue.getPagingStore().startPaging();

      PagingManager pagingManager = server.getPagingManager();

      ServerLocator locator = createInVMNonHALocator();
      ClientSessionFactory sessionFactory = createSessionFactory(locator);
      ClientSession session = addClientSession(sessionFactory.createSession(false, false, true));
      ClientProducer producer = session.createProducer(queueName);
      producer.send(session.createMessage(true));
      Wait.assertEquals(1, () -> pagingManager.getTransactions().size(), 5000, 10);

      pagingManager.rebuildCounters(null).get(30, TimeUnit.SECONDS);
      assertEquals(1, pagingManager.getTransactions().size(), "the rebuild removed an open transaction");

      session.commit();
      session.start();

      ClientConsumer consumer = session.createConsumer(queueName);
      ClientMessage message = consumer.receive(5000);
      assertNotNull(message, "the message was lost although its transaction was committed");
      message.acknowledge();
      session.commit();
   }

   /**
    * The rebuild started with the server can still be running when another one is requested.
    */
   @Test
   public void testRebuildWithTransactionCommittedLater() throws Exception {
      testRebuildWithOpenTransaction(true, false);
   }

   @Test
   public void testRebuildWithTransactionRolledBackLater() throws Exception {
      testRebuildWithOpenTransaction(false, false);
   }

   @Test
   public void testRebuildWithTransactionCommittedMeanwhile() throws Exception {
      testRebuildWithOpenTransaction(true, true);
   }

   @Test
   public void testRebuildWithTransactionRolledBackMeanwhile() throws Exception {
      testRebuildWithOpenTransaction(false, true);
   }

   /**
    * @param commit    commits the transaction, or rolls it back
    * @param meanwhile finishes the transaction after the rebuild reset the counters, and before it reads the pages
    */
   private void testRebuildWithOpenTransaction(boolean commit, boolean meanwhile) throws Exception {
      ActiveMQServer server = createServer(true, true);
      server.getAddressSettingsRepository().addMatch("#", new AddressSettings().setPageSizeBytes(100 * 1024));
      server.start();

      String queueName = getName();
      server.createQueue(QueueConfiguration.of(queueName).setRoutingType(RoutingType.ANYCAST));
      Queue serverQueue = server.locateQueue(queueName);
      // otherwise messages would be read into memory and not be on the counter of the pages only
      serverQueue.pause();
      serverQueue.getPagingStore().startPaging();
      PagingManager pagingManager = server.getPagingManager();

      final int sent = 60;
      final int sentInTX = 10;

      ServerLocator locator = createInVMNonHALocator();
      ClientSessionFactory factory = createSessionFactory(locator);
      ClientSession session = factory.createSession(true, true);
      ClientProducer producer = session.createProducer(queueName);
      for (int i = 0; i < sent; i++) {
         producer.send(session.createMessage(true));
      }
      // one which is already committed has to be counted
      ClientSession txSession = factory.createSession(false, false);
      ClientProducer txProducer = txSession.createProducer(queueName);
      for (int i = 0; i < sentInTX; i++) {
         txProducer.send(txSession.createMessage(true));
      }
      txSession.commit();
      for (int i = 0; i < sentInTX; i++) {
         txProducer.send(txSession.createMessage(true));
      }

      final long countBefore = sent + sentInTX;
      final long countAfter = countBefore + (commit ? sentInTX : 0);
      Wait.assertEquals(countBefore, serverQueue::getMessageCount, 5000, 10);
      // the messages of the open transaction are written asynchronously
      Wait.assertEquals(sent + sentInTX * 2, () -> serverQueue.getPagingStore().getCurrentPage().getNumberOfMessages(), 5000, 10);

      CountDownLatch readPages = new CountDownLatch(1);
      pagingManager.execute(() -> {
         try {
            readPages.await(30, TimeUnit.SECONDS);
         } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
         }
      });
      Future<Object> rebuild;
      try {
         rebuild = pagingManager.rebuildCounters(null);
         if (meanwhile) {
            finish(txSession, commit);
         }
      } finally {
         readPages.countDown();
      }
      rebuild.get(30, TimeUnit.SECONDS);

      if (!meanwhile) {
         assertEquals(countBefore, serverQueue.getMessageCount());
         finish(txSession, commit);
      }
      Wait.assertEquals(countAfter, serverQueue::getMessageCount, 5000, 10);

      serverQueue.resume();
      session.start();
      try (ClientConsumer consumer = session.createConsumer(queueName)) {
         for (int i = 0; i < countAfter; i++) {
            ClientMessage message = consumer.receive(5000);
            assertNotNull(message);
            message.acknowledge();
         }
         assertNull(consumer.receiveImmediate());
      }
      Wait.assertEquals(0L, serverQueue::getMessageCount, 5000, 10);
   }

   private static void finish(ClientSession session, boolean commit) throws Exception {
      if (commit) {
         session.commit();
      } else {
         session.rollback();
      }
   }

   @Test
   public void testOverlappingRebuildsKeepTransactions() throws Exception {
      final int numberOfMessages = 100;

      ActiveMQServer server = createServer(true, true);
      server.start();

      String queueName = getName();
      server.addAddressInfo(new AddressInfo(queueName).addRoutingType(RoutingType.ANYCAST));
      Queue serverQueue = server.createQueue(QueueConfiguration.of(queueName).setRoutingType(RoutingType.ANYCAST));
      serverQueue.getPagingStore().startPaging();

      PagingManager pagingManager = server.getPagingManager();

      ServerLocator locator = createInVMNonHALocator();
      ClientSessionFactory sessionFactory = createSessionFactory(locator);
      ClientSession session = addClientSession(sessionFactory.createSession(false, false, true));
      ClientProducer producer = session.createProducer(queueName);
      for (int i = 0; i < numberOfMessages; i++) {
         producer.send(session.createMessage(true));
         session.commit();
      }
      assertEquals(numberOfMessages, pagingManager.getTransactions().size());

      Future<Object> rebuild = null;
      for (int round = 0; round < 20; round++) {
         for (int i = 0; i < 100; i++) {
            rebuild = pagingManager.rebuildCounters(null);
         }
         rebuild.get(30, TimeUnit.SECONDS);
         assertEquals(numberOfMessages, pagingManager.getTransactions().size(), "a rebuild removed transactions that are still in use");
      }

      // a new rebuild is accepted as soon as the previous one is done
      assertNotSame(rebuild, pagingManager.rebuildCounters(null));

      session.start();
      ClientConsumer consumer = session.createConsumer(queueName);
      for (int i = 0; i < numberOfMessages; i++) {
         ClientMessage message = consumer.receive(5000);
         assertNotNull(message, "lost messages after " + i);
         message.acknowledge();
      }
      session.commit();
   }

   @Test
   public void testRebuildWhileClosingFullPage() throws Exception {
      // the full page is closed, and the new one does not exist yet
      testRebuildWhileOpeningNewPage(store -> null);
   }

   @Test
   public void testRebuildWhileOpeningNewPage() throws Exception {
      // the new page is in place, but getCurrentWritingPage still returns the previous one
      testRebuildWhileOpeningNewPage(store -> {
         try {
            return store.newPageObject(store.getCurrentWritingPage() + 1);
         } catch (Exception e) {
            throw new IllegalStateException(e);
         }
      });
   }

   /**
    * The rebuild can start at any moment while the page writer replaces a full page. The messages on the last page must
    * still be found, or their transactions would be removed.
    */
   private void testRebuildWhileOpeningNewPage(Function<PagingStoreImpl, Page> pageDuringRebuild) throws Exception {
      final int numberOfMessages = 10;
      final AtomicBoolean openingPage = new AtomicBoolean(false);

      Configuration configuration = createDefaultConfig(0, true);
      ActiveMQServer server = new ActiveMQServerImpl(configuration, ManagementFactory.getPlatformMBeanServer(), new ActiveMQSecurityManagerImpl()) {
         @Override
         protected PagingStoreFactoryNIO getPagingStoreFactory() {
            return new PagingStoreFactoryNIO(getStorageManager(), getConfiguration().getPagingLocation(), getConfiguration().getPageSyncTimeout(), getScheduledPool(), getExecutorFactory(), getConfiguration().isJournalSyncNonTransactional(), null) {
               @Override
               public synchronized PagingStore newStore(SimpleString address, AddressSettings settings) {
                  return new PagingStoreImpl(address, getScheduledExecutor(), getConfiguration().getPageSyncTimeout(), getPagingManager(), getStorageManager(), null, this, address, settings, getExecutorFactory().getExecutor(), isSyncNonTransactional()) {
                     @Override
                     public Page getCurrentPage() {
                        return openingPage.get() ? pageDuringRebuild.apply(this) : super.getCurrentPage();
                     }
                  };
               }
            };
         }
      };
      addServer(server);
      server.start();

      String queueName = getName();
      server.addAddressInfo(new AddressInfo(queueName).addRoutingType(RoutingType.ANYCAST));
      Queue serverQueue = server.createQueue(QueueConfiguration.of(queueName).setRoutingType(RoutingType.ANYCAST));
      serverQueue.getPagingStore().startPaging();

      ServerLocator locator = createInVMNonHALocator();
      ClientSessionFactory sessionFactory = createSessionFactory(locator);
      ClientSession session = addClientSession(sessionFactory.createSession(false, false, true));
      ClientProducer producer = session.createProducer(queueName);
      for (int i = 0; i < numberOfMessages; i++) {
         producer.send(session.createMessage(true));
      }
      session.commit();

      PagingManager pagingManager = server.getPagingManager();
      assertEquals(1, pagingManager.getTransactions().size());

      Future<Object> rebuild;
      openingPage.set(true);
      try {
         rebuild = pagingManager.rebuildCounters(null);
      } finally {
         openingPage.set(false);
      }
      rebuild.get(30, TimeUnit.SECONDS);

      assertEquals(1, pagingManager.getTransactions().size(), "the rebuild removed a transaction that is still in use");
      Wait.assertEquals((long) numberOfMessages, serverQueue::getMessageCount, 5000, 10);
   }

   @Test
   public void testRebuildRemovesOnlyFinishedTransactions() throws Exception {
      ActiveMQServer server = createServer(true, true);
      server.start();

      PagingManager pagingManager = server.getPagingManager();

      // none of these has any message on a page
      PageTransactionInfoImpl open = new PageTransactionInfoImpl(1_000_001);
      PageTransactionInfoImpl committed = new PageTransactionInfoImpl(1_000_002);
      PageTransactionInfoImpl rolledBack = new PageTransactionInfoImpl(1_000_003);
      for (PageTransactionInfoImpl tx : new PageTransactionInfoImpl[]{open, committed, rolledBack}) {
         tx.increment(1, 0);
         pagingManager.addTransaction(tx);
      }
      committed.commit();
      rolledBack.rollback();

      pagingManager.rebuildCounters(null).get(30, TimeUnit.SECONDS);

      assertNotNull(pagingManager.getTransaction(open.getTransactionID()));
      assertNull(pagingManager.getTransaction(committed.getTransactionID()));
      assertNull(pagingManager.getTransaction(rolledBack.getTransactionID()));
   }

   // Stride 65536 (2^16) causes all keys to collide in LongObjectHashMap's
   // power-of-2 open-addressing table, reproducing the production hotspot.
   @Test
   public void testRebuildCounterSparseTransactionIDs() throws Exception {
      ActiveMQServer server = createServer(true, true);
      AddressSettings defaultSetting = new AddressSettings().setPageSizeBytes(100 * 1024);
      server.getAddressSettingsRepository().addMatch("#", defaultSetting);
      server.start();

      String queueName = getName();
      server.addAddressInfo(new AddressInfo(queueName).addRoutingType(RoutingType.ANYCAST));
      server.createQueue(QueueConfiguration.of(queueName).setRoutingType(RoutingType.ANYCAST));

      Queue serverQueue = server.locateQueue(queueName);
      assertNotNull(serverQueue);
      serverQueue.getPagingStore().startPaging();

      PagingManager pagingManager = server.getPagingManager();

      final long BASE_ID = 3_000_000_000L;
      final int COUNT = 400_000;
      final long STRIDE = 65_536L;

      for (int i = 0; i < COUNT; i++) {
         PageTransactionInfoImpl tx = new PageTransactionInfoImpl(BASE_ID + (long) i * STRIDE);
         tx.increment(1, 0);
         pagingManager.addTransaction(tx);
      }

      assertEquals(COUNT, pagingManager.getTransactions().size());

      long start = System.nanoTime();
      Future<Object> result = pagingManager.rebuildCounters(new HashSet<>());
      result.get(30, TimeUnit.SECONDS);
      long elapsedMs = (System.nanoTime() - start) / 1_000_000;

      logger.debug("rebuildCounters with {} sparse transactions completed in {} ms", COUNT, elapsedMs);
      assertTrue(elapsedMs < 5_000, "rebuildCounters with sparse transaction IDs took " + elapsedMs + " ms, expected < 10s");
   }
}
