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
package org.apache.activemq.artemis.core.management.impl.view;

import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

import org.apache.activemq.artemis.core.management.impl.view.predicate.ConnectionPredicateFilterPart;
import org.apache.activemq.artemis.core.management.impl.view.predicate.ConnectionFilterPredicate;
import org.apache.activemq.artemis.core.remoting.impl.netty.NettyServerConnection;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.ServerSession;
import org.apache.activemq.artemis.json.JsonObjectBuilder;
import org.apache.activemq.artemis.spi.core.protocol.RemotingConnection;
import org.apache.activemq.artemis.utils.JsonLoader;
import org.apache.activemq.artemis.utils.StringUtil;

public class ConnectionView extends ActiveMQAbstractView<RemotingConnection, ConnectionPredicateFilterPart> {

   private static final String defaultSortField = ConnectionField.CONNECTION_ID.getName();

   private static final List<ConnectionField> dataConnectionFields = List.of(
      ConnectionField.CONNECTION_ID,
      ConnectionField.REMOTE_ADDRESS,
      ConnectionField.USERS,
      ConnectionField.CREATION_TIME,
      ConnectionField.IMPLEMENTATION,
      ConnectionField.PROTOCOL,
      ConnectionField.CLIENT_ID,
      ConnectionField.LOCAL_ADDRESS,
      ConnectionField.SESSION_COUNT,
      ConnectionField.PROXY_ADDRESS,
      ConnectionField.PROXY_PROTOCOL_VERSION);

   private static final List<String> dataFields = dataConnectionFields.stream().map(ConnectionField::getName).toList();

   private final ActiveMQServer server;

   public ConnectionView(ActiveMQServer server) {
      super();
      this.server = server;
      this.predicate = new ConnectionFilterPredicate(server);
   }

   @Override
   public Class getClassT() {
      return RemotingConnection.class;
   }

   @Override
   public JsonObjectBuilder toJson(RemotingConnection connection) {

      List<ServerSession> sessions = server.getSessions(connection.getID().toString());
      Set<String> users = new TreeSet<>();
      for (ServerSession session : sessions) {
         users.add(Objects.requireNonNullElse(session.getUsername(), ""));
      }

      return JsonLoader.createObjectBuilder()
         .add(ConnectionField.CONNECTION_ID.getName(), toString(connection.getID()))
         .add(ConnectionField.REMOTE_ADDRESS.getName(), toString(connection.getRemoteAddress()))
         .add(ConnectionField.USERS.getName(), StringUtil.joinStringList(users, ","))
         .add(ConnectionField.CREATION_TIME.getName(), new Date(connection.getCreationTime()).toString())
         .add(ConnectionField.IMPLEMENTATION.getName(), toString(connection.getClass().getSimpleName()))
         .add(ConnectionField.PROTOCOL.getName(), toString(connection.getProtocolName()))
         .add(ConnectionField.CLIENT_ID.getName(), toString(connection.getClientID()))
         .add(ConnectionField.LOCAL_ADDRESS.getName(), toString(connection.getTransportLocalAddress()))
         .add(ConnectionField.SESSION_COUNT.getName(), sessions.size())
         .add(ConnectionField.PROXY_ADDRESS.getName(), toString(NettyServerConnection.getProxyAddress(connection.getTransportConnection())))
         .add(ConnectionField.PROXY_PROTOCOL_VERSION.getName(), toString(NettyServerConnection.getProxyProtocolVersion(connection.getTransportConnection())));
   }

   /**
    * Same as the default implementation, but finds the sessions of the connection once per element instead of once for
    * each field which needs them, as finding them goes through all the sessions of the broker.
    */
   @Override
   public Map<String, Object> toMap(RemotingConnection connection) {
      if (connection == null) {
         return null;
      }
      List<ServerSession> sessions = getSessions(connection);
      Map<String, Object> map = new LinkedHashMap<>();
      for (ConnectionField field : dataConnectionFields) {
         map.put(field.getName(), toDataValue(getField(connection, sessions, field)));
      }
      return map;
   }

   @Override
   public Object getField(RemotingConnection connection, String fieldName) {
      ConnectionField field = ConnectionField.valueOfName(fieldName);
      // only find the sessions for the fields which need them
      List<ServerSession> sessions = field == ConnectionField.USERS || field == ConnectionField.SESSION_COUNT ? getSessions(connection) : null;
      return getField(connection, sessions, field);
   }

   private static Object getField(RemotingConnection connection, List<ServerSession> sessions, ConnectionField field) {
      return switch (field) {
         case CONNECTION_ID -> connection.getID();
         case REMOTE_ADDRESS -> connection.getRemoteAddress();
         case USERS -> {
            Set<String> users = new TreeSet<>();
            for (ServerSession session : sessions) {
               users.add(Objects.requireNonNullElse(session.getUsername(), ""));
            }
            yield StringUtil.joinStringList(users, ",");
         }
         case CREATION_TIME -> new Date(connection.getCreationTime());
         case IMPLEMENTATION -> connection.getClass().getSimpleName();
         case PROTOCOL -> connection.getProtocolName();
         case CLIENT_ID -> connection.getClientID();
         case LOCAL_ADDRESS -> connection.getTransportLocalAddress();
         case SESSION_COUNT -> sessions.size();
         case PROXY_ADDRESS -> NettyServerConnection.getProxyAddress(connection.getTransportConnection());
         case PROXY_PROTOCOL_VERSION -> NettyServerConnection.getProxyProtocolVersion(connection.getTransportConnection());
         default -> throw new IllegalArgumentException("Unsupported field, " + field.getName());
      };
   }

   private List<ServerSession> getSessions(RemotingConnection connection) {
      return server.getSessions(connection.getID().toString());
   }

   @Override
   public String getDefaultOrderColumn() {
      return defaultSortField;
   }

   @Override
   public List<String> getDataFields() {
      return dataFields;
   }
}
