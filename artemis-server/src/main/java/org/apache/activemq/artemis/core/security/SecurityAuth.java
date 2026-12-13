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
package org.apache.activemq.artemis.core.security;

import org.apache.activemq.artemis.spi.core.protocol.RemotingConnection;

public interface SecurityAuth {

   String getUsername();

   String getPassword();

   RemotingConnection getRemotingConnection();

   String getSecurityDomain();

   /**
    * {@return the key previously passed to {@link #setAuthenticationCacheKey(String)}, or {@code null} if there is none}
    */
   default String getAuthenticationCacheKey() {
      return null;
   }

   /**
    * The key of the authentication cache is a digest of the credentials, and it's needed for every permission check.
    * Implementations whose username, password and connection never change may keep it here so it's only calculated once.
    */
   default void setAuthenticationCacheKey(String authenticationCacheKey) {
   }
}
