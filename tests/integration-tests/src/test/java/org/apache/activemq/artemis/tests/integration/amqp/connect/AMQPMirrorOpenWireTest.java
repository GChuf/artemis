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
package org.apache.activemq.artemis.tests.integration.amqp.connect;

import javax.jms.Connection;
import javax.jms.ConnectionFactory;
import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Session;
import javax.jms.TextMessage;

import org.apache.activemq.artemis.api.core.QueueConfiguration;
import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.core.config.amqpBrokerConnectivity.AMQPBrokerConnectConfiguration;
import org.apache.activemq.artemis.core.config.amqpBrokerConnectivity.AMQPMirrorBrokerConnectionElement;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.Queue;
import org.apache.activemq.artemis.core.server.impl.AddressInfo;
import org.apache.activemq.artemis.tests.integration.amqp.AmqpClientTestSupport;
import org.apache.activemq.artemis.tests.util.CFUtil;
import org.apache.activemq.artemis.utils.Wait;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * OpenWire messages are not core messages, but they are tunneled as core messages over the AMQP connection of the mirror.
 */
public class AMQPMirrorOpenWireTest extends AmqpClientTestSupport {

   private static final int TARGET_PORT = AMQP_PORT + 1;

   private static final int NUMBER_OF_MESSAGES = 10;

   @Override
   protected String getConfiguredProtocols() {
      return "AMQP,CORE,OPENWIRE";
   }

   @Override
   protected ActiveMQServer createServer() throws Exception {
      return createServer(AMQP_PORT, false);
   }

   @Test
   public void testConsumeWithOpenWireFromTarget() throws Exception {
      testConsumeFromTarget("OPENWIRE");
   }

   @Test
   public void testConsumeWithCoreFromTarget() throws Exception {
      testConsumeFromTarget("CORE");
   }

   private void testConsumeFromTarget(String consumerProtocol) throws Exception {
      final ActiveMQServer target = createServer(TARGET_PORT, false);
      final AMQPMirrorBrokerConnectionElement mirror = new AMQPMirrorBrokerConnectionElement().setDurable(true);
      server.getConfiguration().addAMQPConnection(new AMQPBrokerConnectConfiguration("mirror", "tcp://localhost:" + TARGET_PORT).setReconnectAttempts(-1).setRetryInterval(100).addElement(mirror));
      target.start();
      server.start();

      server.addAddressInfo(new AddressInfo(getQueueName()).addRoutingType(RoutingType.ANYCAST).setAutoCreated(false));
      server.createQueue(QueueConfiguration.of(getQueueName()).setRoutingType(RoutingType.ANYCAST).setAddress(getQueueName()).setAutoCreated(false));

      final String[] messageIDs = new String[NUMBER_OF_MESSAGES];
      final ConnectionFactory factory = CFUtil.createConnectionFactory("OPENWIRE", "tcp://localhost:" + AMQP_PORT);
      try (Connection connection = factory.createConnection()) {
         final Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
         final MessageProducer producer = session.createProducer(session.createQueue(getQueueName()));
         for (int i = 0; i < NUMBER_OF_MESSAGES; i++) {
            final TextMessage message = session.createTextMessage("text" + i);
            message.setIntProperty("i", i);
            message.setJMSType("theType");
            producer.send(message);
            messageIDs[i] = message.getJMSMessageID();
         }
      }

      Wait.assertTrue(() -> target.locateQueue(getQueueName()) != null, 5000, 100);
      final Queue targetQueue = target.locateQueue(getQueueName());
      Wait.assertEquals((long) NUMBER_OF_MESSAGES, targetQueue::getMessageCount, 5000, 100);

      final ConnectionFactory targetFactory = CFUtil.createConnectionFactory(consumerProtocol, "tcp://localhost:" + TARGET_PORT);
      try (Connection connection = targetFactory.createConnection()) {
         connection.start();
         final Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
         final MessageConsumer consumer = session.createConsumer(session.createQueue(getQueueName()));
         for (int i = 0; i < NUMBER_OF_MESSAGES; i++) {
            final TextMessage message = (TextMessage) consumer.receive(5000);
            assertNotNull(message);
            assertEquals("text" + i, message.getText());
            assertEquals(i, message.getIntProperty("i"));
            assertEquals("theType", message.getJMSType());
            if (consumerProtocol.equals("OPENWIRE")) {
               assertEquals(messageIDs[i], message.getJMSMessageID());
            }
         }
         assertNull(consumer.receiveNoWait());
      }
      Wait.assertEquals(0L, targetQueue::getMessageCount, 5000, 100);
   }
}
