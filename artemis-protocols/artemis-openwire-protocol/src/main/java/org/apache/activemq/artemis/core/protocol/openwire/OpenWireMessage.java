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

import javax.management.openmbean.CompositeData;
import javax.management.openmbean.OpenDataException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import org.apache.activemq.artemis.api.core.ActiveMQBuffer;
import org.apache.activemq.artemis.api.core.ActiveMQPropertyConversionException;
import org.apache.activemq.artemis.api.core.ICoreMessage;
import org.apache.activemq.artemis.api.core.Message;
import org.apache.activemq.artemis.api.core.RefCountMessage;
import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.core.persistence.CoreMessageObjectPools;
import org.apache.activemq.artemis.core.persistence.Persister;
import org.apache.activemq.artemis.reader.MessageUtil;
import org.apache.activemq.artemis.utils.DataConstants;
import org.apache.activemq.artemis.utils.UUID;
import org.apache.activemq.artemis.utils.collections.TypedProperties;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.MessageId;
import org.apache.activemq.util.ByteSequence;

/**
 * A message received from an OpenWire client, kept in its original form. It is only converted to a core message when it
 * has to be delivered to a consumer using another protocol.
 * <p>
 * The properties set by the broker are kept apart from the ones set by the client. The client properties can stay encoded
 * as long as nobody asks for them, and the consumers don't get to see what the broker has added.
 */
public class OpenWireMessage extends RefCountMessage implements Message {

   private static final String BROKER_PREFIX = "_AMQ";
   private static final String HEADER_PREFIX = "__HDR_";
   private static final String AMQP_PREFIX = Message.PREFIX_AMQP_ANNOTATIONS.toString();

   // the usual size of the headers which are not counted, like the IDs and the destinations, and an upper limit for it
   private static final int OTHER_HEADERS_SIZE = 128;
   private static final int MAX_OTHER_HEADERS_SIZE = 1024;

   private final ActiveMQMessage message;
   private final CoreMessageObjectPools coreMessageObjectPools;
   private final TypedProperties brokerProperties;

   /**
    * The decoded properties of the client, or {@code null} if they were not needed yet. The instance is never modified
    * after it was assigned, as it can be used by many threads.
    */
   private volatile TypedProperties clientProperties;

   private long messageID;
   private SimpleString address;
   private volatile Object userID;
   private boolean paged;
   private volatile Object owner;

   private volatile int encodeSize = -1;
   private volatile int memoryEstimate = -1;

   // the encoded message is only kept from the moment its size is needed until it is written
   private volatile byte[] encodedMessage;
   private volatile int encodedMessageSize = -1;

   public OpenWireMessage(ActiveMQMessage message, CoreMessageObjectPools coreMessageObjectPools) {
      this(message, coreMessageObjectPools, new TypedProperties(INTERNAL_PROPERTY_NAMES_PREDICATE, AMQP_PROPERTY_PREDICATE));
   }

   private OpenWireMessage(ActiveMQMessage message, CoreMessageObjectPools coreMessageObjectPools, TypedProperties brokerProperties) {
      this.message = message;
      this.coreMessageObjectPools = coreMessageObjectPools;
      this.brokerProperties = brokerProperties;
      if (message.getDestination() != null) {
         this.address = SimpleString.of(message.getDestination().getPhysicalName(), coreMessageObjectPools == null ? null : coreMessageObjectPools.getAddressStringSimpleStringPool());
      }
   }

   private OpenWireMessage(OpenWireMessage other) {
      this(copy(other.message), other.coreMessageObjectPools, new TypedProperties(other.brokerProperties));
      this.clientProperties = other.clientProperties;
      this.messageID = other.messageID;
      this.address = other.address;
      this.userID = other.userID;
   }

   /**
    * Copies the headers. The body and the encoded properties are shared with the copy.
    */
   static ActiveMQMessage copy(ActiveMQMessage message) {
      final ActiveMQMessage copy = (ActiveMQMessage) message.copy();
      // these are left out by ActiveMQMessage
      copy.setDroppable(message.isDroppable());
      copy.setCluster(message.getCluster());
      return copy;
   }

   static boolean isBrokerProperty(SimpleString key) {
      return isBrokerProperty(key.toString());
   }

   static boolean isBrokerProperty(String key) {
      return key.startsWith(BROKER_PREFIX) || key.startsWith(HEADER_PREFIX) || key.equals(MessageUtil.CONNECTION_ID_PROPERTY_NAME_STRING) || key.startsWith(AMQP_PREFIX);
   }

   /**
    * {@return the original message, it must not be modified}
    */
   public ActiveMQMessage getAMQMessage() {
      return message;
   }

   // Properties ---------------------------------------------------------------------------------

   private TypedProperties getClientProperties() {
      TypedProperties properties = this.clientProperties;
      if (properties == null) {
         properties = OpenWireMessageConverter.toTypedProperties(decodeProperties());
         this.clientProperties = properties;
      }
      return properties;
   }

   private Map<String, Object> decodeProperties() {
      try {
         return OpenWireMessageConverter.decodeProperties(message.getMarshalledProperties());
      } catch (IOException e) {
         throw new ActiveMQPropertyConversionException(e.getMessage());
      }
   }

   /**
    * Replaces the properties of the client, both the encoded ones and the decoded ones.
    */
   void setClientProperties(Map<String, Object> properties) {
      try {
         message.setMarshalledProperties(OpenWireMessageConverter.encodeProperties(properties));
      } catch (IOException e) {
         throw new ActiveMQPropertyConversionException(e.getMessage());
      }
      this.clientProperties = OpenWireMessageConverter.toTypedProperties(properties);
      messageChanged();
   }

   private TypedProperties propertiesOf(SimpleString key) {
      return isBrokerProperty(key) ? brokerProperties : getClientProperties();
   }

   private synchronized Message put(SimpleString key, Object value) {
      if (isBrokerProperty(key)) {
         return setBrokerProperty(key, value);
      }
      final Map<String, Object> properties = decodeProperties();
      properties.put(key.toString(), value instanceof SimpleString ? value.toString() : value);
      setClientProperties(properties);
      return this;
   }

   private static SimpleString key(String key) {
      return SimpleString.of(key);
   }

   /**
    * Some of the headers are stored as properties in core messages, and they are also used that way in filters.
    */
   private Object getHeader(SimpleString key) {
      if (OpenWireConstants.JMS_TYPE_PROPERTY.equals(key)) {
         return SimpleString.of(message.getType());
      } else if (OpenWireConstants.JMS_CORRELATION_ID_PROPERTY.equals(key)) {
         return SimpleString.of(message.getCorrelationId());
      } else if (MessageUtil.REPLYTO_HEADER_NAME.equals(key)) {
         return getReplyTo();
      } else if (OpenWireConstants.AMQ_MSG_MESSAGE_ID.equals(key)) {
         final MessageId id = message.getMessageId();
         return id == null ? null : SimpleString.of(id.toString());
      } else if (Message.HDR_GROUP_ID.equals(key)) {
         return getGroupID();
      }
      return null;
   }

   @Override
   public Object getObjectProperty(SimpleString key) {
      final Object header = getHeader(key);
      return header != null ? header : propertiesOf(key).getProperty(key);
   }

   @Override
   public Object getObjectProperty(String key) {
      return getObjectProperty(key(key));
   }

   @Override
   public Object removeProperty(SimpleString key) {
      if (isBrokerProperty(key)) {
         return removeBrokerProperty(key);
      }
      synchronized (this) {
         final Object removed = getClientProperties().getProperty(key);
         if (getClientProperties().containsProperty(key)) {
            final Map<String, Object> properties = decodeProperties();
            properties.remove(key.toString());
            setClientProperties(properties);
         }
         return removed;
      }
   }

   @Override
   public Object removeProperty(String key) {
      return removeProperty(key(key));
   }

   @Override
   public boolean containsProperty(SimpleString key) {
      return getHeader(key) != null || propertiesOf(key).containsProperty(key);
   }

   @Override
   public boolean containsProperty(String key) {
      return containsProperty(key(key));
   }

   @Override
   public Set<SimpleString> getPropertyNames() {
      final Set<SimpleString> names = new HashSet<>(getClientProperties().getPropertyNames());
      names.addAll(brokerProperties.getPropertyNames());
      return names;
   }

   @Override
   public Message setBrokerProperty(SimpleString key, Object value) {
      TypedProperties.setObjectProperty(key, value, brokerProperties);
      return this;
   }

   @Override
   public Object getBrokerProperty(SimpleString key) {
      return brokerProperties.getProperty(key);
   }

   @Override
   public Object removeBrokerProperty(SimpleString key) {
      return brokerProperties.removeProperty(key);
   }

   TypedProperties getBrokerProperties() {
      return brokerProperties;
   }

   @Override
   public Message putExtraBytesProperty(SimpleString key, byte[] value) {
      return setBrokerProperty(key, value);
   }

   @Override
   public byte[] getExtraBytesProperty(SimpleString key) {
      return brokerProperties.getBytesProperty(key);
   }

   @Override
   public byte[] removeExtraBytesProperty(SimpleString key) {
      return (byte[]) brokerProperties.removeProperty(key);
   }

   @Override
   public Object getAnnotation(SimpleString key) {
      return getObjectProperty(key);
   }

   @Override
   public void clearInternalProperties() {
      brokerProperties.clearInternalProperties();
   }

   @Override
   public void clearAMQPProperties() {
      brokerProperties.clearAMQPProperties();
   }

   @Override
   public Object getDuplicateProperty() {
      return getBrokerProperty(Message.HDR_DUPLICATE_DETECTION_ID);
   }

   @Override
   public SimpleString getLastValueProperty() {
      return brokerProperties.getSimpleStringProperty(Message.HDR_LAST_VALUE_NAME);
   }

   @Override
   public Message setLastValueProperty(SimpleString lastValueName) {
      return setBrokerProperty(Message.HDR_LAST_VALUE_NAME, lastValueName);
   }

   @Override
   public String getValidatedUserID() {
      final SimpleString user = brokerProperties.getSimpleStringProperty(Message.HDR_VALIDATED_USER);
      return user == null ? null : user.toString();
   }

   @Override
   public Message setValidatedUserID(String validatedUserID) {
      return setBrokerProperty(Message.HDR_VALIDATED_USER, SimpleString.of(validatedUserID));
   }

   @Override
   public RoutingType getRoutingType() {
      final Object type = getBrokerProperty(Message.HDR_ROUTING_TYPE);
      return type instanceof Byte value ? RoutingType.getType(value) : null;
   }

   @Override
   public Message setRoutingType(RoutingType routingType) {
      if (routingType == null) {
         removeBrokerProperty(Message.HDR_ROUTING_TYPE);
      } else {
         brokerProperties.putByteProperty(Message.HDR_ROUTING_TYPE, routingType.getType());
      }
      return this;
   }

   @Override
   public Long getScheduledDeliveryTime() {
      return getBrokerProperty(Message.HDR_SCHEDULED_DELIVERY_TIME) instanceof Number time ? time.longValue() : 0L;
   }

   @Override
   public Message setScheduledDeliveryTime(Long time) {
      if (time == null || time == 0) {
         removeBrokerProperty(Message.HDR_SCHEDULED_DELIVERY_TIME);
      } else {
         brokerProperties.putLongProperty(Message.HDR_SCHEDULED_DELIVERY_TIME, time);
      }
      return this;
   }

   // Headers ------------------------------------------------------------------------------------

   @Override
   public String getProtocolName() {
      return OpenWireProtocolManagerFactory.OPENWIRE_PROTOCOL_NAME;
   }

   @Override
   public void setPaged() {
      this.paged = true;
   }

   @Override
   public boolean isPaged() {
      return paged;
   }

   @Override
   public Object getOwner() {
      return owner;
   }

   @Override
   public void setOwner(Object owner) {
      this.owner = owner;
   }

   @Override
   public SimpleString getReplyTo() {
      return message.getReplyTo() == null ? null : OpenWireMessageConverter.toCoreReplyTo(message.getReplyTo());
   }

   @Override
   public Message setReplyTo(SimpleString address) {
      message.setReplyTo(address == null ? null : ActiveMQDestination.createDestination(address.toString(), ActiveMQDestination.QUEUE_TYPE));
      messageChanged();
      return this;
   }

   @Override
   public Message copy() {
      return new OpenWireMessage(this);
   }

   @Override
   public Message copy(long newID) {
      return copy().setMessageID(newID);
   }

   @Override
   public long getMessageID() {
      return messageID;
   }

   @Override
   public Message setMessageID(long id) {
      this.messageID = id;
      return this;
   }

   @Override
   public long getExpiration() {
      return message.getExpiration();
   }

   @Override
   public Message setExpiration(long expiration) {
      message.setExpiration(expiration);
      messageChanged();
      return this;
   }

   /**
    * The other protocols expect an UUID. It is derived from the OpenWire message ID, so it doesn't change when the message
    * is redelivered or after the broker is restarted.
    */
   @Override
   public Object getUserID() {
      Object id = this.userID;
      if (id == null) {
         final MessageId messageId = message.getMessageId();
         if (messageId != null) {
            // the result is always the same, so it does not matter if two threads do this at the same time
            id = new UUID(java.util.UUID.nameUUIDFromBytes(messageId.toString().getBytes(StandardCharsets.UTF_8)));
            this.userID = id;
         }
      }
      return id;
   }

   @Override
   public Message setUserID(Object userID) {
      this.userID = userID;
      return this;
   }

   @Override
   public boolean isDurable() {
      return message.isPersistent();
   }

   @Override
   public Message setDurable(boolean durable) {
      message.setPersistent(durable);
      messageChanged();
      return this;
   }

   @Override
   public String getAddress() {
      return address == null ? null : address.toString();
   }

   @Override
   public Message setAddress(String address) {
      return setAddress(SimpleString.of(address));
   }

   @Override
   public SimpleString getAddressSimpleString() {
      return address;
   }

   @Override
   public Message setAddress(SimpleString address) {
      // The destination of the original message is left alone, as consumers get their own copy with the right address
      this.address = address;
      return this;
   }

   @Override
   public long getTimestamp() {
      return message.getTimestamp();
   }

   @Override
   public Message setTimestamp(long timestamp) {
      message.setTimestamp(timestamp);
      messageChanged();
      return this;
   }

   @Override
   public SimpleString getGroupID() {
      return SimpleString.of(message.getGroupID(), coreMessageObjectPools == null ? null : coreMessageObjectPools.getGroupIdStringSimpleStringPool());
   }

   @Override
   public Message setGroupID(SimpleString groupID) {
      return setGroupID(groupID == null ? null : groupID.toString());
   }

   @Override
   public Message setGroupID(String groupID) {
      message.setGroupID(groupID);
      messageChanged();
      return this;
   }

   @Override
   public int getGroupSequence() {
      return message.getGroupSequence();
   }

   @Override
   public Message setGroupSequence(int sequence) {
      message.setGroupSequence(sequence);
      messageChanged();
      return this;
   }

   @Override
   public Object getCorrelationID() {
      return message.getCorrelationId();
   }

   @Override
   public Message setCorrelationID(Object correlationID) {
      message.setCorrelationId(correlationID == null ? null : correlationID.toString());
      messageChanged();
      return this;
   }

   @Override
   public byte getPriority() {
      return message.getPriority();
   }

   @Override
   public Message setPriority(byte priority) {
      message.setPriority(priority);
      messageChanged();
      return this;
   }

   // Size and persistence -----------------------------------------------------------------------

   @Override
   public int getEncodeSize() {
      // The metrics ask for the size many times for each message. It must be cheap, and it must not change, otherwise the
      // metrics would not add up.
      int size = this.encodeSize;
      if (size < 0) {
         size = calculateEncodeSize(message);
         this.encodeSize = size;
      }
      return size;
   }

   /**
    * {@return the approximate size of the message, without encoding it}
    */
   static int calculateEncodeSize(org.apache.activemq.command.Message message) {
      return length(message.getContent()) + calculateHeaderSize(message) + OTHER_HEADERS_SIZE;
   }

   /**
    * {@return the size this message could have once it is stored, here or on another broker}
    * <p>
    * The message is converted when it is sent to another broker, and a core message needs two bytes for each character. The
    * body can be stored as a large message then, but the headers always have to fit.
    */
   public static int calculateMaxStoredSize(org.apache.activemq.command.Message message) {
      return length(message.getContent()) + 2 * calculateHeaderSize(message) + MAX_OTHER_HEADERS_SIZE;
   }

   private static int calculateHeaderSize(org.apache.activemq.command.Message message) {
      return length(message.getMarshalledProperties()) + length(message.getCorrelationId()) + length(message.getType()) +
         length(message.getGroupID()) + length(message.getUserID());
   }

   private static int length(ByteSequence bytes) {
      return bytes == null ? 0 : bytes.getLength();
   }

   private static int length(String string) {
      return string == null ? 0 : string.length();
   }

   @Override
   public int getMemoryEstimate() {
      // this has to be the same when the message is added to and removed from an address
      int estimate = this.memoryEstimate;
      if (estimate < 0) {
         estimate = message.getSize();
         this.memoryEstimate = estimate;
      }
      return estimate;
   }

   @Override
   public long getPersistentSize() {
      return getEncodeSize();
   }

   @Override
   public void messageChanged() {
      encodedMessage = null;
      encodedMessageSize = -1;
   }

   private byte[] getEncodedMessage() {
      byte[] encoded = this.encodedMessage;
      if (encoded == null) {
         try {
            encoded = OpenWireMessageConverter.encodeForStorage(message);
         } catch (IOException e) {
            throw new IllegalStateException("Cannot encode OpenWire message " + messageID, e);
         }
         this.encodedMessage = encoded;
         this.encodedMessageSize = encoded.length;
      }
      return encoded;
   }

   @Override
   public Persister<Message> getPersister() {
      return OpenWireMessagePersister.getInstance();
   }

   /**
    * The other broker may not know this type of message yet. A core message carries everything an OpenWire consumer needs,
    * so it is converted.
    */
   @Override
   public Persister<Message> getWireCompatiblePersister(int embedWireVersion) {
      return null;
   }

   @Override
   public int getPersistSize() {
      final int size = this.encodedMessageSize;
      return DataConstants.SIZE_INT + (size >= 0 ? size : getEncodedMessage().length) + brokerProperties.getEncodeSize();
   }

   @Override
   public void persist(ActiveMQBuffer targetRecord) {
      final byte[] encoded = getEncodedMessage();
      targetRecord.writeInt(encoded.length);
      targetRecord.writeBytes(encoded);
      brokerProperties.encode(targetRecord.byteBuf());
      this.encodedMessage = null;
   }

   static OpenWireMessage load(ActiveMQBuffer record, CoreMessageObjectPools pools) {
      final int size = record.readInt();
      final int end = record.readerIndex() + size;
      final ActiveMQMessage message;
      try {
         message = OpenWireMessageConverter.decodeFromStorage(new ByteBufInputStream(record.byteBuf(), size));
      } catch (IOException e) {
         throw new IllegalStateException("Cannot decode OpenWire message", e);
      }
      record.readerIndex(end);
      final OpenWireMessage loaded = new OpenWireMessage(message, pools);
      loaded.brokerProperties.decode(record.byteBuf(), pools == null ? null : pools.getPropertiesDecoderPools());
      loaded.encodedMessageSize = size;
      return loaded;
   }

   @Override
   public void reloadPersistence(ActiveMQBuffer record, CoreMessageObjectPools pools) {
      throw new UnsupportedOperationException("OpenWire messages are loaded by " + OpenWireMessagePersister.class.getSimpleName());
   }

   @Override
   public void receiveBuffer(ByteBuf buffer) {
      throw new UnsupportedOperationException();
   }

   @Override
   public void sendBuffer(ByteBuf buffer, int deliveryCount) {
      throw new UnsupportedOperationException();
   }

   // Conversion ---------------------------------------------------------------------------------

   @Override
   public ICoreMessage toCore() {
      return toCore(coreMessageObjectPools);
   }

   @Override
   public ICoreMessage toCore(CoreMessageObjectPools coreMessageObjectPools) {
      try {
         // the properties are already decoded, so the conversion does not have to do it again
         final ActiveMQMessage withoutProperties = copy(message);
         withoutProperties.clearProperties();
         final ICoreMessage coreMessage = OpenWireMessageConverter.convertToCore(withoutProperties, coreMessageObjectPools);
         final TypedProperties decoded = this.clientProperties;
         if (decoded != null) {
            decoded.forEach(coreMessage::putObjectProperty);
         } else {
            // decoded straight into the core message, and not kept: they are rarely needed again
            OpenWireMessageConverter.putProperties(decodeProperties(), coreMessage);
         }
         brokerProperties.forEach(coreMessage::putObjectProperty);
         coreMessage.setUserID(getUserID());
         coreMessage.setMessageID(messageID);
         coreMessage.setAddress(address);
         return coreMessage;
      } catch (Exception e) {
         throw new ActiveMQPropertyConversionException(e.getMessage());
      }
   }

   @Override
   public String getStringBody() {
      return toCore().getStringBody();
   }

   @Override
   public Map<String, Object> toMap(int valueSizeLimit) {
      return toCore().toMap(valueSizeLimit);
   }

   @Override
   public Map<String, Object> toPropertyMap(int valueSizeLimit) {
      return toCore().toPropertyMap(valueSizeLimit);
   }

   @Override
   public CompositeData toCompositeData(int fieldsLimit, int deliveryCount) throws OpenDataException {
      return toCore().toCompositeData(fieldsLimit, deliveryCount);
   }

   // Property access by type --------------------------------------------------------------------

   @Override
   public Message putBooleanProperty(String key, boolean value) {
      return put(key(key), value);
   }

   @Override
   public Message putByteProperty(String key, byte value) {
      return put(key(key), value);
   }

   @Override
   public Message putBytesProperty(String key, byte[] value) {
      return put(key(key), value);
   }

   @Override
   public Message putShortProperty(String key, short value) {
      return put(key(key), value);
   }

   @Override
   public Message putCharProperty(String key, char value) {
      return put(key(key), value);
   }

   @Override
   public Message putIntProperty(String key, int value) {
      return put(key(key), value);
   }

   @Override
   public Message putLongProperty(String key, long value) {
      return put(key(key), value);
   }

   @Override
   public Message putFloatProperty(String key, float value) {
      return put(key(key), value);
   }

   @Override
   public Message putDoubleProperty(String key, double value) {
      return put(key(key), value);
   }

   @Override
   public Message putStringProperty(String key, String value) {
      return put(key(key), SimpleString.of(value));
   }

   @Override
   public Message putObjectProperty(String key, Object value) {
      return put(key(key), value);
   }

   @Override
   public Message putBooleanProperty(SimpleString key, boolean value) {
      return put(key, value);
   }

   @Override
   public Message putByteProperty(SimpleString key, byte value) {
      return put(key, value);
   }

   @Override
   public Message putBytesProperty(SimpleString key, byte[] value) {
      return put(key, value);
   }

   @Override
   public Message putShortProperty(SimpleString key, short value) {
      return put(key, value);
   }

   @Override
   public Message putCharProperty(SimpleString key, char value) {
      return put(key, value);
   }

   @Override
   public Message putIntProperty(SimpleString key, int value) {
      return put(key, value);
   }

   @Override
   public Message putLongProperty(SimpleString key, long value) {
      return put(key, value);
   }

   @Override
   public Message putFloatProperty(SimpleString key, float value) {
      return put(key, value);
   }

   @Override
   public Message putDoubleProperty(SimpleString key, double value) {
      return put(key, value);
   }

   @Override
   public Message putStringProperty(SimpleString key, SimpleString value) {
      return put(key, value);
   }

   @Override
   public Message putStringProperty(SimpleString key, String value) {
      return put(key, SimpleString.of(value));
   }

   @Override
   public Message putObjectProperty(SimpleString key, Object value) {
      return put(key, value);
   }

   @Override
   public Boolean getBooleanProperty(String key) {
      return getBooleanProperty(key(key));
   }

   @Override
   public Byte getByteProperty(String key) {
      return getByteProperty(key(key));
   }

   @Override
   public Double getDoubleProperty(String key) {
      return getDoubleProperty(key(key));
   }

   @Override
   public Integer getIntProperty(String key) {
      return getIntProperty(key(key));
   }

   @Override
   public Long getLongProperty(String key) {
      return getLongProperty(key(key));
   }

   @Override
   public Short getShortProperty(String key) {
      return getShortProperty(key(key));
   }

   @Override
   public Float getFloatProperty(String key) {
      return getFloatProperty(key(key));
   }

   @Override
   public String getStringProperty(String key) {
      return getStringProperty(key(key));
   }

   @Override
   public SimpleString getSimpleStringProperty(String key) {
      return getSimpleStringProperty(key(key));
   }

   @Override
   public byte[] getBytesProperty(String key) {
      return getBytesProperty(key(key));
   }

   @Override
   public Boolean getBooleanProperty(SimpleString key) {
      return propertiesOf(key).getBooleanProperty(key);
   }

   @Override
   public Byte getByteProperty(SimpleString key) {
      return propertiesOf(key).getByteProperty(key);
   }

   @Override
   public Double getDoubleProperty(SimpleString key) {
      return propertiesOf(key).getDoubleProperty(key);
   }

   @Override
   public Integer getIntProperty(SimpleString key) {
      return propertiesOf(key).getIntProperty(key);
   }

   @Override
   public Long getLongProperty(SimpleString key) {
      return propertiesOf(key).getLongProperty(key);
   }

   @Override
   public Short getShortProperty(SimpleString key) {
      return propertiesOf(key).getShortProperty(key);
   }

   @Override
   public Float getFloatProperty(SimpleString key) {
      return propertiesOf(key).getFloatProperty(key);
   }

   @Override
   public String getStringProperty(SimpleString key) {
      final SimpleString value = getSimpleStringProperty(key);
      return value == null ? null : value.toString();
   }

   @Override
   public SimpleString getSimpleStringProperty(SimpleString key) {
      final Object header = getHeader(key);
      return header != null ? (SimpleString) header : propertiesOf(key).getSimpleStringProperty(key);
   }

   @Override
   public byte[] getBytesProperty(SimpleString key) {
      return propertiesOf(key).getBytesProperty(key);
   }

   @Override
   public String toString() {
      return "OpenWireMessage [messageID=" + messageID + ", address=" + address + ", durable=" + isDurable() + ", priority=" + getPriority() +
         ", timestamp=" + getTimestamp() + ", expiration=" + getExpiration() + ", openWireMessageID=" + message.getMessageId() +
         ", size=" + getEncodeSize() + ", brokerProperties=" + brokerProperties + "]";
   }
}
