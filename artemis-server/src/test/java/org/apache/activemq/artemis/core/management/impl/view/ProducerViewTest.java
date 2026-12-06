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
package org.apache.activemq.artemis.core.management.impl.view;

import java.util.List;
import java.util.Map;

import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.ServerProducer;
import org.apache.activemq.artemis.core.server.ServerSession;
import org.apache.activemq.artemis.spi.core.protocol.RemotingConnection;
import org.apache.activemq.artemis.spi.core.remoting.Connection;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class ProducerViewTest extends ViewTest {

   @Test
   public void testDefaultViewNullOptions() {
      ProducerView producerView = new ProducerView(Mockito.mock(ActiveMQServer.class));
      // sanity check to ensure this doesn't just blow up
      producerView.setOptions(null);
   }

   @Test
   public void testDefaultViewEmptyOptions() {
      ProducerView producerView = new ProducerView(Mockito.mock(ActiveMQServer.class));
      // sanity check to ensure this doesn't just blow up
      producerView.setOptions("");
   }

   @Test
   public void testViewLegacySort() {
      ProducerView view = new ProducerView(Mockito.mock(ActiveMQServer.class));
      assertNotEquals("user", view.getDefaultOrderColumn());
      view.setOptions(createLegacyJsonFilter("user", "EQUALS", "123", "user", "asc"));
      assertEquals("user", view.getSortField());
   }

   @Test
   public void testToMap() {
      ActiveMQServer server = Mockito.mock(ActiveMQServer.class);
      ServerSession session = Mockito.mock(ServerSession.class);
      RemotingConnection remotingConnection = Mockito.mock(RemotingConnection.class);
      Mockito.when(server.getSessionByID("mySession")).thenReturn(session);
      Mockito.when(session.getName()).thenReturn("mySession");
      Mockito.when(session.getUsername()).thenReturn("myUser");
      Mockito.when(session.getRemotingConnection()).thenReturn(remotingConnection);
      Mockito.when(remotingConnection.getTransportConnection()).thenReturn(Mockito.mock(Connection.class));
      ServerProducer producer = Mockito.mock(ServerProducer.class);
      Mockito.when(producer.getSessionID()).thenReturn("mySession");
      Mockito.when(producer.getAddress()).thenReturn("myAddress");
      Mockito.when(producer.getMessagesSent()).thenReturn(5L);

      ProducerView view = new ProducerView(server);
      Map<String, Object> map = view.toMap(producer);

      assertEquals(view.getDataFields(), List.copyOf(map.keySet()));
      assertEquals("mySession", map.get(ProducerField.SESSION.getName()));
      assertEquals("myUser", map.get(ProducerField.USER.getName()));
      assertEquals(5L, map.get(ProducerField.MESSAGE_SENT.getName()));
      // the session is found once for all the fields
      Mockito.verify(server, Mockito.times(1)).getSessionByID("mySession");
   }

   @Test
   public void testToMapWithoutSession() {
      ServerProducer producer = Mockito.mock(ServerProducer.class);
      Mockito.when(producer.getSessionID()).thenReturn("mySession");

      assertNull(new ProducerView(Mockito.mock(ActiveMQServer.class)).toMap(producer));
   }
}
