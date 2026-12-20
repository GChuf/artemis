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
package org.apache.activemq.artemis.tests.performance.jmh;

import java.io.File;
import java.nio.file.Files;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.core.paging.impl.PagingManagerImpl;
import org.apache.activemq.artemis.core.paging.impl.PagingStoreFactoryNIO;
import org.apache.activemq.artemis.core.paging.impl.PagingStoreImpl;
import org.apache.activemq.artemis.core.persistence.impl.nullpm.NullStorageManager;
import org.apache.activemq.artemis.core.settings.impl.AddressFullMessagePolicy;
import org.apache.activemq.artemis.core.settings.impl.AddressSettings;
import org.apache.activemq.artemis.core.settings.impl.HierarchicalObjectRepository;
import org.apache.activemq.artemis.utils.actors.OrderedExecutorFactory;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/**
 * The size changes of an address while it is below its limit, which is what every message routed to a queue and
 * acknowledged from it does. Run it with more threads ({@code -t}) to see the cost with several producers and consumers.
 */
@State(Scope.Benchmark)
@Fork(2)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 8, time = 1)
public class PagingStoreAddSizeBenchmark {

   private static final int MESSAGE_SIZE = 1024;

   @Param({"BLOCK", "FAIL", "PAGE"})
   private AddressFullMessagePolicy policy;

   private ExecutorService threadPool;
   private ScheduledExecutorService scheduledExecutor;
   private File directory;
   private PagingStoreImpl store;

   @Setup
   public void init() throws Exception {
      threadPool = Executors.newCachedThreadPool(runnable -> {
         final Thread thread = new Thread(runnable, "paging-benchmark");
         thread.setDaemon(true);
         return thread;
      });
      scheduledExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
         final Thread thread = new Thread(runnable, "paging-benchmark-scheduled");
         thread.setDaemon(true);
         return thread;
      });
      directory = Files.createTempDirectory("paging-benchmark").toFile();

      final OrderedExecutorFactory executorFactory = new OrderedExecutorFactory(threadPool);
      final NullStorageManager storageManager = new NullStorageManager();
      final PagingStoreFactoryNIO storeFactory = new PagingStoreFactoryNIO(storageManager, directory, 1000, scheduledExecutor, executorFactory, false, null);
      final AddressSettings settings = new AddressSettings().setMaxSizeBytes(100L * 1024 * 1024).setAddressFullMessagePolicy(policy);
      final PagingManagerImpl pagingManager = new PagingManagerImpl(storeFactory, new HierarchicalObjectRepository<>());
      final SimpleString address = SimpleString.of("benchmark");
      store = new PagingStoreImpl(address, scheduledExecutor, 1000, pagingManager, storageManager, null, storeFactory, address, settings, executorFactory.getExecutor(), false);
   }

   @TearDown
   public void tearDown() throws Exception {
      store.stop();
      scheduledExecutor.shutdownNow();
      threadPool.shutdownNow();
      threadPool.awaitTermination(10, TimeUnit.SECONDS);
      Files.deleteIfExists(directory.toPath());
   }

   /**
    * A message is routed to a queue and acknowledged.
    */
   @Benchmark
   public void addAndRemoveMessage() {
      store.addSize(MESSAGE_SIZE);
      store.addSize(-MESSAGE_SIZE);
   }
}
