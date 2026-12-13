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
package org.apache.activemq.artemis.core.management.impl;

import org.apache.activemq.artemis.api.core.TransportConfiguration;
import org.apache.activemq.artemis.core.persistence.OperationContext;
import org.apache.activemq.artemis.core.persistence.StorageManager;
import org.apache.activemq.artemis.core.persistence.impl.journal.OperationContextImpl;
import org.apache.activemq.artemis.spi.core.remoting.Acceptor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class AbstractControlTest {

   @BeforeEach
   @AfterEach
   public void clearContext() {
      OperationContextImpl.clearContext();
   }

   @Test
   public void testGetterOnlyWaitsForItsOwnOperations() throws Exception {
      StorageManager storageManager = Mockito.mock(StorageManager.class);
      Mockito.when(storageManager.isStarted()).thenReturn(true);
      AcceptorControlImpl control = newAcceptorControl(storageManager);

      assertEquals("acceptor", control.getName());
      Mockito.verify(storageManager, Mockito.never()).waitOnOperations();
      assertNull(OperationContextImpl.getContext());

      // operations which used the storage have a context, and these have to be waited for
      OperationContextImpl.setContext(Mockito.mock(OperationContext.class));
      assertEquals("acceptor", control.getName());
      Mockito.verify(storageManager).waitOnOperations();
   }

   private static AcceptorControlImpl newAcceptorControl(StorageManager storageManager) throws Exception {
      return new AcceptorControlImpl(Mockito.mock(Acceptor.class), storageManager, new TransportConfiguration("factory", null, "acceptor"));
   }
}
