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

import javax.management.Notification;
import javax.management.NotificationBroadcasterSupport;
import javax.management.NotificationListener;
import java.util.ArrayList;
import java.util.List;

import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.api.core.management.CoreNotificationType;
import org.apache.activemq.artemis.api.core.management.ManagementHelper;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.management.ManagementService;
import org.apache.activemq.artemis.utils.collections.TypedProperties;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ActiveMQServerControlImplTest {

   @Test
   public void testNotificationsOnlyBroadcastToListeners() throws Exception {
      ActiveMQServer server = Mockito.mock(ActiveMQServer.class);
      Mockito.when(server.getManagementService()).thenReturn(Mockito.mock(ManagementService.class));
      NotificationBroadcasterSupport broadcaster = Mockito.spy(new NotificationBroadcasterSupport());
      ActiveMQServerControlImpl control = new ActiveMQServerControlImpl(null, new ConfigurationImpl(), null, null, server, null, null, broadcaster);

      control.onNotification(newNotification("first"));
      Mockito.verify(broadcaster, Mockito.never()).sendNotification(Mockito.any());

      List<Notification> received = new ArrayList<>();
      NotificationListener listener = (notification, handback) -> received.add(notification);
      control.addNotificationListener(listener, null, null);
      control.onNotification(newNotification("second"));
      assertEquals(1, received.size());
      assertEquals(CoreNotificationType.BINDING_ADDED.toString(), received.get(0).getType());
      assertTrue(received.get(0).getMessage().contains("second"));
      // the ones without a listener are still counted
      assertEquals(2, received.get(0).getSequenceNumber());

      control.removeNotificationListener(listener);
      control.onNotification(newNotification("third"));
      assertEquals(1, received.size());
   }

   private static org.apache.activemq.artemis.core.server.management.Notification newNotification(String address) {
      TypedProperties properties = new TypedProperties();
      properties.putSimpleStringProperty(ManagementHelper.HDR_ADDRESS, SimpleString.of(address));
      return new org.apache.activemq.artemis.core.server.management.Notification("id", CoreNotificationType.BINDING_ADDED, properties);
   }
}
