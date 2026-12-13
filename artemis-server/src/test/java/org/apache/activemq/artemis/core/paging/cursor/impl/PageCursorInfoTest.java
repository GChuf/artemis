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
package org.apache.activemq.artemis.core.paging.cursor.impl;

import java.util.concurrent.atomic.AtomicInteger;

import org.apache.activemq.artemis.core.paging.PagingStore;
import org.apache.activemq.artemis.core.paging.cursor.PageCursorProvider;
import org.apache.activemq.artemis.core.paging.cursor.PageSubscriptionCounter;
import org.apache.activemq.artemis.core.paging.impl.Page;
import org.apache.activemq.artemis.core.persistence.impl.nullpm.NullStorageManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PageCursorInfoTest {

   private static final int MESSAGES = 10;

   private final AtomicInteger tasks = new AtomicInteger();
   private final PagingStore pageStore = Mockito.mock(PagingStore.class);
   private final PageCursorProvider cursorProvider = Mockito.mock(PageCursorProvider.class);
   private final Page page = Mockito.mock(Page.class);
   private PageSubscriptionImpl.PageCursorInfo info;

   @BeforeEach
   public void setUp() throws Exception {
      Mockito.when(page.getNumberOfMessages()).thenReturn(MESSAGES);
      Mockito.when(pageStore.usePage(1L, true, false)).thenReturn(page);
      Mockito.when(pageStore.isStorePaging()).thenReturn(true);
      Mockito.doAnswer(invocation -> {
         tasks.incrementAndGet();
         invocation.getArgument(0, Runnable.class).run();
         return null;
      }).when(pageStore).execute(Mockito.any());

      PageSubscriptionImpl subscription = new PageSubscriptionImpl(cursorProvider, pageStore, new NullStorageManager(), null, 1, true, Mockito.mock(PageSubscriptionCounter.class));
      info = subscription.getPageInfo(1);
   }

   private void ack(int from, int to) {
      for (int i = from; i < to; i++) {
         info.addACK(new PagePositionImpl(1, i));
      }
   }

   @Test
   public void testExecutorNotUsedForIncompletePage() throws Exception {
      // the first one has to find out the number of messages
      ack(0, 1);
      assertEquals(1, tasks.get());

      ack(1, MESSAGES - 1);
      assertEquals(1, tasks.get());
      assertFalse(info.isDone());

      ack(MESSAGES - 1, MESSAGES);
      assertTrue(info.isDone());
      assertTrue(tasks.get() > 1);
   }

   @Test
   public void testPendingDeliveryFinishedAfterLastAck() throws Exception {
      info.incrementPendingTX();
      ack(0, MESSAGES);
      assertFalse(info.isDone());

      int tasksBefore = tasks.get();
      info.decrementPendingTX();
      assertTrue(info.isDone());
      assertTrue(tasks.get() > tasksBefore);
   }

   @Test
   public void testOpenPageIsAlwaysChecked() throws Exception {
      // more messages can be written to an open page, so its number of messages can't be relied upon
      Mockito.when(page.isOpen()).thenReturn(true);
      ack(0, MESSAGES - 1);
      assertEquals(MESSAGES - 1, tasks.get());
   }

   @Test
   public void testCheckedWhenPagingStopped() throws Exception {
      ack(0, 2);
      int tasksBefore = tasks.get();
      Mockito.when(pageStore.isStorePaging()).thenReturn(false);
      ack(2, 3);
      assertTrue(tasks.get() > tasksBefore);
   }
}
