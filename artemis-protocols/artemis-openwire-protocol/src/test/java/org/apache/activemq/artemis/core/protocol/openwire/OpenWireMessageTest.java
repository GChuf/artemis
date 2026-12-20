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
package org.apache.activemq.artemis.core.protocol.openwire;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ScheduledMessage;
import org.apache.activemq.artemis.api.core.ActiveMQBuffer;
import org.apache.activemq.artemis.api.core.ActiveMQBuffers;
import org.apache.activemq.artemis.api.core.ICoreMessage;
import org.apache.activemq.artemis.api.core.Message;
import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.core.filter.impl.FilterImpl;
import org.apache.activemq.artemis.core.protocol.openwire.amq.AMQConsumer;
import org.apache.activemq.artemis.core.server.MessageReference;
import org.apache.activemq.artemis.core.server.Queue;
import org.apache.activemq.artemis.core.server.impl.MessageReferenceImpl;
import org.apache.activemq.artemis.reader.MessageUtil;
import org.apache.activemq.artemis.spi.core.protocol.EmbedMessageUtil;
import org.apache.activemq.artemis.spi.core.protocol.MessagePersister;
import org.apache.activemq.artemis.utils.UUIDGenerator;
import org.apache.activemq.command.ActiveMQBytesMessage;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQObjectMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.MessageId;
import org.apache.activemq.command.ProducerId;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.util.ByteSequence;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class OpenWireMessageTest {

   private static final String MESSAGE_ID = "ID:host-123-456-1:1:1:1:7";
   private static final SimpleString ADDRESS = SimpleString.of("theAddress");

   private final OpenWireFormat wireFormat = new OpenWireFormat();

   private static ActiveMQTextMessage createTextMessage(String text) throws Exception {
      final ActiveMQTextMessage message = new ActiveMQTextMessage();
      message.setMessageId(new MessageId(MESSAGE_ID));
      message.setDestination(new ActiveMQQueue("original"));
      message.setReplyTo(new ActiveMQQueue("reply"));
      message.setPersistent(true);
      message.setPriority((byte) 7);
      message.setTimestamp(1234);
      message.setType("theType");
      message.setCorrelationId("theCorrelation");
      message.setText(text);
      message.setStringProperty("color", "red");
      message.setIntProperty("number", 5);
      return message;
   }

   /**
    * Sends the message through the wire format, so it is in the same state as a message received from a client
    */
   private OpenWireMessage receive(ActiveMQMessage message) throws Exception {
      final ActiveMQMessage received = (ActiveMQMessage) wireFormat.unmarshal(wireFormat.marshal(message));
      final OpenWireMessage result = OpenWireMessageConverter.inbound(received, wireFormat, null);
      result.setMessageID(99);
      result.setAddress(ADDRESS);
      return result;
   }

   private ActiveMQMessage dispatch(Message message) throws Exception {
      final MessageReference reference = new MessageReferenceImpl(message, Mockito.mock(Queue.class));
      reference.incrementDeliveryCount();
      final AMQConsumer consumer = Mockito.mock(AMQConsumer.class);
      Mockito.when(consumer.getOpenwireDestination()).thenReturn(new ActiveMQQueue(ADDRESS.toString()));
      return (ActiveMQMessage) OpenWireMessageConverter.createMessageDispatch(reference, message, wireFormat, consumer, UUIDGenerator.getInstance().generateUUID(), 0).getMessage();
   }

   private static OpenWireMessage storeAndLoad(Message message) {
      final int size = message.getPersister().getEncodeSize(message);
      final ActiveMQBuffer buffer = ActiveMQBuffers.dynamicBuffer(size);
      message.getPersister().encode(buffer, message);
      assertEquals(size, buffer.writerIndex());
      // something else could be following the message
      buffer.writeLong(42);
      final OpenWireMessage loaded = assertInstanceOf(OpenWireMessage.class, MessagePersister.getInstance().decode(buffer, null, null));
      assertEquals(size, buffer.readerIndex());
      return loaded;
   }

   @Test
   public void testStoreAndLoad() throws Exception {
      MessagePersister.registerPersister(OpenWireMessagePersister.getInstance());
      final OpenWireMessage message = receive(createTextMessage("h\u00e9llo"));
      message.setRoutingType(RoutingType.ANYCAST);
      message.setBrokerProperty(Message.HDR_ORIGINAL_ADDRESS, SimpleString.of("before"));

      final OpenWireMessage loaded = storeAndLoad(message);

      assertEquals(99, loaded.getMessageID());
      assertEquals(ADDRESS, loaded.getAddressSimpleString());
      assertTrue(loaded.isDurable());
      assertEquals(7, loaded.getPriority());
      assertEquals(1234, loaded.getTimestamp());
      assertEquals(RoutingType.ANYCAST, loaded.getRoutingType());
      assertEquals(SimpleString.of("before"), loaded.getBrokerProperty(Message.HDR_ORIGINAL_ADDRESS));
      assertEquals("red", loaded.getStringProperty("color"));
      assertEquals(5, loaded.getIntProperty("number"));
      assertEquals(message.getUserID(), loaded.getUserID());
      assertEquals(message.getEncodeSize(), loaded.getEncodeSize());
      final ActiveMQTextMessage received = (ActiveMQTextMessage) dispatch(loaded);
      assertEquals("h\u00e9llo", received.getText());
      assertEquals(MESSAGE_ID, received.getMessageId().toString());

      // and once more, after it was changed
      loaded.setExpiration(5678);
      loaded.putStringProperty("color", "blue");
      final OpenWireMessage changed = storeAndLoad(loaded);
      assertEquals(5678, changed.getExpiration());
      assertEquals("blue", changed.getStringProperty("color"));
      assertEquals(5, changed.getIntProperty("number"));
   }

   @Test
   public void testBrokerPropertiesAreNotSentToConsumers() throws Exception {
      final OpenWireMessage message = receive(createTextMessage("text"));
      final ByteSequence properties = message.getAMQMessage().getMarshalledProperties();

      message.setRoutingType(RoutingType.MULTICAST);
      message.putStringProperty(MessageUtil.CONNECTION_ID_PROPERTY_NAME, "client");
      message.putLongProperty(Message.HDR_ORIG_MESSAGE_ID, 3);

      assertSame(properties, message.getAMQMessage().getMarshalledProperties(), "the properties of the client should not be encoded again");
      assertEquals("client", message.getStringProperty(MessageUtil.CONNECTION_ID_PROPERTY_NAME));
      assertEquals(Map.of("color", "red", "number", 5).keySet(), dispatch(message).getProperties().keySet());

      final ICoreMessage core = message.toCore();
      assertEquals(RoutingType.MULTICAST, core.getRoutingType());
      assertEquals("client", core.getStringProperty(MessageUtil.CONNECTION_ID_PROPERTY_NAME));
      assertEquals("red", core.getStringProperty("color"));
   }

   @Test
   public void testFailureCauseIsSentToConsumers() throws Exception {
      final OpenWireMessage message = receive(createTextMessage("text"));
      message.setBrokerProperty(OpenWireConstants.AMQ_MSG_DLQ_DELIVERY_FAILURE_CAUSE_PROPERTY, SimpleString.of("cause"));

      assertEquals("cause", dispatch(message).getProperty(ActiveMQMessage.DLQ_DELIVERY_FAILURE_CAUSE_PROPERTY));
   }

   @Test
   public void testInstructionsFromClient() throws Exception {
      final ActiveMQTextMessage sent = createTextMessage("text");
      sent.setLongProperty(ScheduledMessage.AMQ_SCHEDULED_DELAY, 100_000);
      sent.setStringProperty(Message.HDR_DUPLICATE_DETECTION_ID.toString(), "dup");
      sent.setStringProperty(Message.HDR_GROUP_ID.toString(), "group");
      sent.setProperty("nested", List.of("a", "b"));
      final long before = System.currentTimeMillis();

      final OpenWireMessage message = receive(sent);

      assertTrue(message.getScheduledDeliveryTime() >= before + 100_000);
      assertTrue(message.getScheduledDeliveryTime() <= System.currentTimeMillis() + 100_000);
      assertFalse(message.containsProperty(ScheduledMessage.AMQ_SCHEDULED_DELAY));
      assertEquals(SimpleString.of("dup"), message.getDuplicateProperty());
      assertEquals(SimpleString.of("group"), message.getGroupID());
      final ActiveMQMessage received = dispatch(message);
      assertEquals(Map.of("color", 1, "number", 1, "nested", 1).keySet(), received.getProperties().keySet());
      assertInstanceOf(List.class, received.getProperties().get("nested"));
   }

   /**
    * A message consumed from a mirrored queue has these properties, and the client could be sending it again
    */
   @Test
   public void testMirrorPropertiesFromClientAreRemoved() throws Exception {
      final ActiveMQTextMessage sent = createTextMessage("text");
      sent.setLongProperty("x-opt-amq-mr-id", 5);

      final OpenWireMessage message = receive(sent);
      message.clearAMQPProperties();

      assertFalse(message.containsProperty("x-opt-amq-mr-id"));
      assertFalse(message.toCore().containsProperty("x-opt-amq-mr-id"));
      assertNull(dispatch(message).getProperty("x-opt-amq-mr-id"));
   }

   @Test
   public void testFilters() throws Exception {
      final OpenWireMessage message = receive(createTextMessage("text"));

      assertTrue(FilterImpl.createFilter("color = 'red' AND number > 4").match(message));
      assertFalse(FilterImpl.createFilter("color = 'blue'").match(message));
      assertTrue(FilterImpl.createFilter("JMSType = 'theType' AND JMSCorrelationID = 'theCorrelation'").match(message));
      assertTrue(FilterImpl.createFilter(OpenWireConstants.AMQ_MSG_MESSAGE_ID + " = '" + MESSAGE_ID + "'").match(message));
      assertTrue(FilterImpl.createFilter("AMQPriority = 7 AND AMQDurable = 'DURABLE'").match(message));
      assertTrue(FilterImpl.createFilter("missing IS NULL").match(message));
   }

   @Test
   public void testConsumersDoNotShareHeaders() throws Exception {
      final OpenWireMessage message = receive(createTextMessage("text"));

      final ActiveMQMessage first = dispatch(message);
      final ActiveMQMessage second = dispatch(message);

      assertNotSame(first, second);
      assertNotSame(first.getMessageId(), second.getMessageId());
      first.setRedeliveryCounter(8);
      first.setStringProperty("color", "blue");
      assertEquals(0, second.getRedeliveryCounter());
      assertEquals("red", second.getProperty("color"));
      assertEquals("red", message.getStringProperty("color"));
      assertEquals(ActiveMQDestination.createDestination("original", ActiveMQDestination.QUEUE_TYPE), message.getAMQMessage().getDestination());
      assertEquals(ADDRESS.toString(), first.getDestination().getPhysicalName());
   }

   @Test
   public void testCopyIsIndependent() throws Exception {
      final OpenWireMessage message = receive(createTextMessage("text"));
      message.setRoutingType(RoutingType.ANYCAST);

      final Message copy = message.copy(100);
      copy.setAddress("other");
      copy.setExpiration(1);
      copy.putStringProperty("color", "blue");
      copy.setRoutingType(RoutingType.MULTICAST);
      copy.removeProperty("number");

      assertEquals(99, message.getMessageID());
      assertEquals(ADDRESS, message.getAddressSimpleString());
      assertEquals(0, message.getExpiration());
      assertEquals("red", message.getStringProperty("color"));
      assertTrue(message.containsProperty("number"));
      assertEquals(RoutingType.ANYCAST, message.getRoutingType());
      assertEquals(100, copy.getMessageID());
      assertEquals("blue", copy.getStringProperty("color"));
      assertFalse(copy.containsProperty("number"));
   }

   @Test
   public void testConvertToCore() throws Exception {
      final ActiveMQTextMessage sent = createTextMessage("text");
      sent.setProperty("nested", List.of("a", "b"));
      final OpenWireMessage message = receive(sent);

      final ICoreMessage core = message.toCore();

      assertEquals("red", core.getStringProperty("color"));
      assertEquals(5, core.getIntProperty("number"));
      // the core properties cannot hold a list
      assertEquals("[a, b]", core.getStringProperty("nested"));
      assertEquals("text", core.getStringBody());
      assertEquals(99, core.getMessageID());
      assertEquals(ADDRESS, core.getAddressSimpleString());
      assertEquals(SimpleString.of("queue://reply"), core.getReplyTo());
      assertEquals(message.getReplyTo(), core.getReplyTo());
      assertNotNull(core.getUserID());
      assertEquals(core.getUserID(), message.toCore().getUserID());
   }

   /**
    * This is what happens if the message is sent to another broker as a core message, and consumed with OpenWire there
    */
   @Test
   public void testConvertToCoreAndBack() throws Exception {
      final ActiveMQTextMessage sent = createTextMessage("text");
      sent.setProducerId(new ProducerId("ID:host-123-456-1:1:1:1"));
      sent.setDataStructure(new ProducerId("ID:data:1:1:1"));

      final ActiveMQTextMessage received = (ActiveMQTextMessage) dispatch(receive(sent).toCore());

      assertEquals("text", received.getText());
      assertEquals(sent.getMessageId(), received.getMessageId());
      assertEquals(sent.getProducerId(), received.getProducerId());
      assertEquals(sent.getDataStructure(), received.getDataStructure());
      assertEquals("theType", received.getType());
      assertEquals("theCorrelation", received.getCorrelationId());
      assertEquals("red", received.getProperty("color"));
   }

   @Test
   public void testSendToAnotherBroker() throws Exception {
      final OpenWireMessage message = receive(createTextMessage("text"));
      message.putExtraBytesProperty(Message.HDR_ROUTE_TO_IDS, new byte[]{1, 2});

      final ICoreMessage sent = EmbedMessageUtil.embedAsCoreMessage(message, EmbedMessageUtil.EMBED_WIRE_VERSION_2);

      assertEquals(Message.TEXT_TYPE, sent.getType(), "brokers which don't know the type of this message could not read it");
      assertSame(sent, EmbedMessageUtil.extractEmbedded(sent, null));
      assertArrayEquals(new byte[]{1, 2}, sent.getExtraBytesProperty(Message.HDR_ROUTE_TO_IDS));
      assertEquals(MESSAGE_ID, dispatch(sent).getMessageId().toString());
   }

   @Test
   public void testMessageCreatedByTheBroker() throws Exception {
      final ActiveMQTextMessage advisory = createTextMessage("text");

      final OpenWireMessage message = OpenWireMessageConverter.inbound(advisory, wireFormat, null);

      assertEquals("red", message.getStringProperty("color"));
      message.putStringProperty("color", "blue");
      assertEquals("blue", dispatch(message).getProperty("color"));
   }

   @Test
   public void testMessageWithoutProperties() throws Exception {
      final ActiveMQMessage sent = new ActiveMQMessage();
      sent.setMessageId(new MessageId(MESSAGE_ID));
      final OpenWireMessage message = receive(sent);

      assertTrue(message.getPropertyNames().isEmpty());
      assertTrue(message.getEncodeSize() > 0, "empty messages have to be counted too");
      assertNull(message.removeProperty("missing"));
      assertNull(message.getReplyTo());
      assertNull(message.getGroupID());
      assertTrue(dispatch(message).getProperties().isEmpty());
      message.putIntProperty("added", 1);
      assertEquals(1, dispatch(message).getProperty("added"));
   }

   @Test
   public void testBrokenMessagesAreRejected() throws Exception {
      final ActiveMQTextMessage brokenProperties = createTextMessage("text");
      brokenProperties.clearProperties();
      brokenProperties.setMarshalledProperties(new ByteSequence(new byte[]{0, 0, 0, 1, 0, 3, 'a'}));
      assertThrows(IOException.class, () -> OpenWireMessageConverter.inbound(brokenProperties, wireFormat, null));

      final ActiveMQTextMessage tooLong = new ActiveMQTextMessage();
      tooLong.setContent(new ByteSequence(new byte[]{0, 0, 0, 9, 'a'}));
      assertThrows(IOException.class, () -> OpenWireMessageConverter.inbound(tooLong, wireFormat, null));

      final ActiveMQTextMessage invalidCharacter = new ActiveMQTextMessage();
      invalidCharacter.setContent(new ByteSequence(new byte[]{0, 0, 0, 1, (byte) 0xff}));
      assertThrows(IOException.class, () -> OpenWireMessageConverter.inbound(invalidCharacter, wireFormat, null));
   }

   @Test
   public void testVerifiedBodyIsNotChanged() throws Exception {
      for (boolean compressed : new boolean[]{true, false}) {
         final ActiveMQConnection connection = Mockito.mock(ActiveMQConnection.class);
         Mockito.when(connection.isUseCompression()).thenReturn(compressed);

         final ActiveMQBytesMessage bytes = new ActiveMQBytesMessage();
         bytes.setConnection(connection);
         bytes.writeBytes(new byte[1000]);
         final ActiveMQMapMessage map = new ActiveMQMapMessage();
         map.setConnection(connection);
         map.setString("key", "value");
         final ActiveMQStreamMessage stream = new ActiveMQStreamMessage();
         stream.setConnection(connection);
         stream.writeString("value");
         final ActiveMQObjectMessage object = new ActiveMQObjectMessage();
         object.setConnection(connection);
         object.setObject("value");
         final ActiveMQTextMessage text = new ActiveMQTextMessage();
         text.setConnection(connection);
         text.setText("h\u00e9llo");

         for (ActiveMQMessage sent : List.of(bytes, map, stream, object, text)) {
            sent.setMessageId(new MessageId(MESSAGE_ID));
            sent.storeContent();
            assertEquals(compressed, sent.isCompressed());
            final ByteSequence expected = sent.getContent();

            final OpenWireMessage message = receive(sent);
            message.toCore();
            final ActiveMQMessage received = (ActiveMQMessage) wireFormat.unmarshal(wireFormat.marshal(dispatch(message)));

            assertEquals(compressed, received.isCompressed());
            assertArrayEquals(Arrays.copyOfRange(expected.getData(), expected.getOffset(), expected.getOffset() + expected.getLength()),
                              Arrays.copyOfRange(received.getContent().getData(), received.getContent().getOffset(), received.getContent().getOffset() + received.getContent().getLength()),
                              sent.getClass().getSimpleName());
         }
      }
   }

   @Test
   public void testSizeDoesNotChange() throws Exception {
      final OpenWireMessage message = receive(createTextMessage("text"));
      final int size = message.getEncodeSize();
      final int estimate = message.getMemoryEstimate();

      message.putStringProperty("another", "property");
      message.setRoutingType(RoutingType.ANYCAST);

      // these are added to and removed from counters, so the result has to be the same each time
      assertEquals(size, message.getEncodeSize());
      assertEquals(size, message.getPersistentSize());
      assertEquals(estimate, message.getMemoryEstimate());
   }

   @Test
   public void testStorageFormat() throws Exception {
      final OpenWireFormat format = new OpenWireFormat(12);
      format.setTightEncodingEnabled(true);
      format.setCacheEnabled(false);
      format.setSizePrefixDisabled(true);
      final OpenWireMessage message = receive(createTextMessage("text"));

      final ByteSequence expected = format.marshal(message.getAMQMessage());
      expected.compact();

      assertArrayEquals(expected.getData(), OpenWireMessageConverter.encodeForStorage(message.getAMQMessage()));
   }
}
