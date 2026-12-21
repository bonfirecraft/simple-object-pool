package today.bonfire.oss.sop;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import today.bonfire.oss.sop.exceptions.PoolTimeoutException;

import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static today.bonfire.oss.sop.TestSupport.awaitUntil;

/** Edge cases found during the v3 hardening review. */
@Timeout(30)
class SimpleObjectPoolHardeningTest {

  private static final Duration AWAIT = Duration.ofSeconds(5);

  /** Minimal counting factory with an optional gate on validation. */
  static class GatedFactory implements PooledObjectFactory<TestPoolObject> {
    final AtomicInteger  created   = new AtomicInteger();
    final AtomicInteger  destroyed = new AtomicInteger();
    volatile CountDownLatch validationGate;

    @Override
    public TestPoolObject createObject() {
      created.incrementAndGet();
      return new TestPoolObject();
    }

    @Override
    public void destroyObject(TestPoolObject obj) {
      destroyed.incrementAndGet();
      obj.destroy();
    }

    @Override
    public boolean isObjectValid(TestPoolObject obj) {
      CountDownLatch gate = validationGate;
      if (gate != null) {
        try {
          gate.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return obj.isValid();
    }
  }

  @Test
  void destroyAllIdleObjectsAlsoRemovesObjectUnderIdleTest() throws Exception {
    var factory = new GatedFactory();
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder()
                                                                 .maxPoolSize(2)
                                                                 .evictionPolicy(SimpleObjectPoolConfig.EvictionPolicy.NONE)
                                                                 .testWhileIdle(true)
                                                                 .build(), factory)) {
      pool.addObjects(1);
      var inTest = new CountDownLatch(1);
      factory.validationGate = inTest;

      var evictor = Thread.ofVirtual().start(pool::evict);
      awaitUntil("evictor removed the object from idle for testing", AWAIT, () -> pool.idleObjectCount() == 0 && pool.currentPoolSize() == 1);

      pool.destroyAllIdleObjects();
      assertThat(pool.currentPoolSize()).as("object under test still counted until the test finishes").isEqualTo(1);

      inTest.countDown();
      evictor.join();
      assertThat(pool.currentPoolSize()).as("object under test must not survive a clear").isZero();
      assertThat(factory.destroyed.get()).isEqualTo(1);
    }
  }

  @Test
  void hugeWaitDurationMeansWaitNotImmediateTimeout() throws Exception {
    var factory = new GatedFactory();
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder().maxPoolSize(1).build(), factory)) {
      TestPoolObject held = pool.borrowObject();
      var got = new CountDownLatch(1);
      var waiter = Thread.ofVirtual().start(() -> {
        // Duration.ofDays(100_000).toNanos() overflows a long; must behave as "wait", not "timed out".
        pool.borrowObject(Duration.ofDays(100_000));
        got.countDown();
      });
      awaitUntil("waiter parked", AWAIT, () -> pool.waitingCount() == 1);
      TestSupport.assertNeverDuring("waiter must not time out", Duration.ofMillis(200), () -> got.getCount() == 0 || !waiter.isAlive());
      pool.returnObject(held);
      assertThat(got.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void subMillisecondMaintenanceIntervalIsAccepted() {
    var factory = new GatedFactory();
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder()
                                                                 .maxPoolSize(2)
                                                                 .minPoolSize(1)
                                                                 .durationBetweenEvictionsRuns(Duration.ofNanos(500))
                                                                 .build(), factory)) {
      awaitUntil("maintenance fills minPoolSize", AWAIT, () -> pool.idleObjectCount() == 1);
    }
  }

  @Test
  void idleTimeoutEvictionKeepsMinPoolSizeIdleEvenWhenManyAreBorrowed() throws Exception {
    var factory = new GatedFactory();
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder()
                                                                 .maxPoolSize(5)
                                                                 .minPoolSize(2)
                                                                 .evictionPolicy(SimpleObjectPoolConfig.EvictionPolicy.NONE)
                                                                 .objEvictionTimeout(Duration.ZERO) // everything idle is "expired"
                                                                 .testWhileIdle(false)
                                                                 .build(), factory)) {
      pool.addObjects(5);
      TestPoolObject a = pool.borrowObject();
      TestPoolObject b = pool.borrowObject();
      TestPoolObject c = pool.borrowObject();
      // 3 borrowed, 2 idle: eviction compares the idle count with minPoolSize, not the total.
      pool.evict();
      assertThat(factory.destroyed.get()).as("idle count equals minPoolSize, nothing to evict").isZero();
      assertThat(pool.idleObjectCount()).isEqualTo(2);

      pool.returnObject(a);
      pool.evict();
      assertThat(factory.destroyed.get()).as("one idle above minPoolSize is evicted").isEqualTo(1);
      assertThat(pool.idleObjectCount()).isEqualTo(2);
      pool.returnObject(b);
      pool.returnObject(c);
    }
  }

  @Test
  void zeroWaitOnExhaustedPoolThrowsWithoutParking() throws Exception {
    var factory = new GatedFactory();
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder().maxPoolSize(1).build(), factory)) {
      TestPoolObject held = pool.borrowObject();
      assertThatThrownBy(() -> pool.borrowObject(Duration.ZERO)).isInstanceOf(PoolTimeoutException.class);
      assertThat(pool.waitingCount()).isZero();
      pool.returnObject(held);
    }
  }

  @Test
  void errorFromCreateObjectDoesNotLeakACapacitySlot() {
    var factory = new GatedFactory() {
      @Override
      public TestPoolObject createObject() {
        throw new NoClassDefFoundError("simulated static-init failure");
      }
    };
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder().maxPoolSize(1).waitingForObjectTimeout(Duration.ZERO).build(), factory)) {
      for (int i = 0; i < 3; i++) {
        assertThatThrownBy(pool::borrowObject).isInstanceOf(NoClassDefFoundError.class);
      }
      // With a leaked slot the next borrow would hit the capacity limit and time out instead of reaching the factory.
      assertThat(pool.currentPoolSize()).isZero();
      assertThatThrownBy(pool::borrowObject).isInstanceOf(NoClassDefFoundError.class);
    }
  }

  @Test
  void errorFromActivateOrPassivateDestroysObjectAndFreesSlot() throws Exception {
    var factory = new GatedFactory() {
      volatile boolean        failPassivate;
      volatile TestPoolObject failActivate;

      @Override
      public void activateObject(TestPoolObject obj) {
        if (obj == failActivate) throw new AssertionError("activate");
      }

      @Override
      public void passivateObject(TestPoolObject obj) {
        if (failPassivate) throw new AssertionError("passivate");
      }
    };
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder().maxPoolSize(1).waitingForObjectTimeout(Duration.ZERO).build(), factory)) {
      TestPoolObject first = pool.borrowObject();
      factory.failPassivate = true;
      pool.returnObject(first); // Error inside passivate: object destroyed, slot freed, no exception to the caller
      assertThat(first.isDestroyed()).isTrue();
      assertThat(pool.currentPoolSize()).isZero();
      factory.failPassivate = false;

      TestPoolObject second = pool.borrowObject();
      pool.returnObject(second);
      factory.failActivate = second;
      TestPoolObject third = pool.borrowObject(); // idle object fails activation with an Error, a fresh one is created
      assertThat(third).isNotSameAs(second);
      assertThat(second.isDestroyed()).isTrue();
      assertThat(pool.currentPoolSize()).isEqualTo(1);
      factory.failActivate = null;
      pool.returnObject(third);
    }
  }

  @Test
  void validationBudgetDoesNotCapIdleTimeoutEviction() throws Exception {
    var factory = new GatedFactory();
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder()
                                                                 .maxPoolSize(10)
                                                                 .minPoolSize(0)
                                                                 .numValidationsPerEvictionRun(0)
                                                                 .objEvictionTimeout(Duration.ZERO)
                                                                 .durationBetweenEvictionsRuns(Duration.ofMillis(20))
                                                                 .build(), factory)) {
      pool.addObjects(10);
      awaitUntil("all expired idle objects evicted by the scheduled run despite a zero validation budget", AWAIT, () -> pool.currentPoolSize() == 0);
      assertThat(factory.destroyed.get()).isEqualTo(10);
    }
  }

  @Test
  void applyPropagatesTheFunctionsExceptionAndReturnsObjectBroken() {
    var factory = new GatedFactory();
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder().maxPoolSize(1).build(), factory)) {
      assertThatThrownBy(() -> pool.apply(obj -> {
        throw new IllegalStateException("boom");
      })).isInstanceOf(IllegalStateException.class).hasMessage("boom");
      assertThat(factory.destroyed.get()).isEqualTo(1);
      assertThat(pool.currentPoolSize()).isZero();
      assertThat(pool.<Integer>apply(obj -> 42)).isEqualTo(42);
      assertThat(pool.idleObjectCount()).isEqualTo(1);
    }
  }

  @Test
  void evictionPolicySortSurvivesConcurrentBorrowCountChanges() throws Exception {
    var factory = new GatedFactory();
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder()
                                                                 .maxPoolSize(64)
                                                                 .evictionPolicy(SimpleObjectPoolConfig.EvictionPolicy.LEAST_USED)
                                                                 .numValidationsPerEvictionRun(8)
                                                                 .durationBetweenEvictionsRuns(Duration.ofMillis(5))
                                                                 .objEvictionTimeout(Duration.ofHours(1))
                                                                 .build(), factory)) {
      pool.addObjects(64);
      var stop = new java.util.concurrent.atomic.AtomicBoolean();
      var errors = new AtomicInteger();
      var workers = new java.util.ArrayList<Thread>();
      for (int i = 0; i < 8; i++) {
        workers.add(Thread.ofVirtual().start(() -> {
          while (!stop.get()) {
            try {
              pool.returnObject(pool.borrowObject());
            } catch (Throwable t) {
              errors.incrementAndGet();
            }
          }
        }));
      }
      Thread.sleep(300); // let many sorted eviction runs overlap with borrow-count mutation
      stop.set(true);
      for (Thread w : workers) w.join();
      assertThat(errors.get()).isZero();
      assertThat(pool.currentPoolSize()).isEqualTo(64);
    }
  }

  @Test
  void unclosedPoolIsNotPinnedByTheScheduler() throws Exception {
    WeakReference<SimpleObjectPool<TestPoolObject>> ref = createAndDropPool();
    for (int i = 0; i < 50 && ref.get() != null; i++) {
      System.gc();
      Thread.sleep(50);
    }
    assertThat(ref.get()).as("a pool that is dropped without close() must be collectable").isNull();
  }

  private static WeakReference<SimpleObjectPool<TestPoolObject>> createAndDropPool() {
    var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder()
                                                            .maxPoolSize(2)
                                                            .minPoolSize(1)
                                                            .durationBetweenEvictionsRuns(Duration.ofMillis(20))
                                                            .abandonedTimeout(Duration.ofSeconds(1))
                                                            .durationBetweenAbandonCheckRuns(Duration.ofMillis(20))
                                                            .build(), new GatedFactory());
    pool.prepare();
    return new WeakReference<>(pool);
  }

  @Test
  void shouldEvictDoesNotConsumeValidationBudget() throws Exception {
    assertCheapEvictionDoesNotConsumeValidationBudget(true);
  }

  @Test
  void idleTimeoutEvictionDoesNotConsumeValidationBudget() throws Exception {
    assertCheapEvictionDoesNotConsumeValidationBudget(false);
  }

  private static void assertCheapEvictionDoesNotConsumeValidationBudget(boolean useShouldEvict) throws Exception {
    var createdObjects    = new CopyOnWriteArrayList<TestPoolObject>();
    var validated         = new CopyOnWriteArrayList<TestPoolObject>();
    var captured          = new AtomicBoolean();
    var reachedFourth     = new CountDownLatch(1);
    var obj1Destroyed     = new AtomicBoolean();
    var obj2Destroyed     = new AtomicBoolean();
    var obj3Destroyed     = new AtomicBoolean();
    var validatedSnapshot = new AtomicReference<List<TestPoolObject>>();

    var factory = new GatedFactory() {
      @Override
      public TestPoolObject createObject() {
        TestPoolObject obj = super.createObject();
        createdObjects.add(obj);
        return obj;
      }

      @Override
      public boolean shouldEvict(TestPoolObject obj, PooledObject<TestPoolObject> info) {
        if (useShouldEvict && !createdObjects.isEmpty() && obj == createdObjects.get(0)) {
          return true;
        }
        if (createdObjects.size() >= 4 && obj == createdObjects.get(3) && captured.compareAndSet(false, true)) {
          obj1Destroyed.set(createdObjects.get(0).isDestroyed());
          obj2Destroyed.set(createdObjects.get(1).isDestroyed());
          obj3Destroyed.set(createdObjects.get(2).isDestroyed());
          validatedSnapshot.set(List.copyOf(validated));
          reachedFourth.countDown();
        }
        return false;
      }

      @Override
      public boolean isObjectValid(TestPoolObject obj) {
        validated.add(obj);
        if (createdObjects.size() >= 3 && (obj == createdObjects.get(1) || obj == createdObjects.get(2))) {
          return false;
        }
        return super.isObjectValid(obj);
      }
    };

    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder()
                                                                 .maxPoolSize(4)
                                                                 .minPoolSize(useShouldEvict ? 0 : 3)
                                                                 .evictionPolicy(SimpleObjectPoolConfig.EvictionPolicy.OLDEST_FIRST)
                                                                 .numValidationsPerEvictionRun(1)
                                                                 .testWhileIdle(true)
                                                                 .objEvictionTimeout(useShouldEvict ? Duration.ofHours(1) : Duration.ZERO)
                                                                 .durationBetweenEvictionsRuns(Duration.ofMillis(300))
                                                                 .build(), factory)) {
      assertThat(pool.addObjects(4)).isEqualTo(4);
      assertThat(reachedFourth.await(5, TimeUnit.SECONDS)).as("first scheduled eviction run examined the fourth object").isTrue();

      assertThat(obj1Destroyed.get()).as("first object was cheaply evicted").isTrue();
      assertThat(obj2Destroyed.get()).as("second object still received the single validation budget and was evicted").isTrue();
      assertThat(obj3Destroyed.get()).as("third object was not validated once the budget was spent").isFalse();
      assertThat(validatedSnapshot.get()).containsExactly(createdObjects.get(1));
    }
  }

  @Test
  void evictSkipsPassivationWhenIdleValidationFails() {
    var createdObjects = new ArrayList<TestPoolObject>();
    var calls          = new ArrayList<String>();
    var factory = new GatedFactory() {
      @Override
      public TestPoolObject createObject() {
        TestPoolObject obj = super.createObject();
        createdObjects.add(obj);
        return obj;
      }

      @Override
      public void activateObject(TestPoolObject obj) {
        calls.add("activate " + obj.seq());
      }

      @Override
      public boolean isObjectValid(TestPoolObject obj) {
        calls.add("validate " + obj.seq());
        return obj == createdObjects.get(0);
      }

      @Override
      public void passivateObject(TestPoolObject obj) {
        calls.add("passivate " + obj.seq());
      }

      @Override
      public void destroyObject(TestPoolObject obj) {
        calls.add("destroy " + obj.seq());
        super.destroyObject(obj);
      }
    };

    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder()
                                                                 .maxPoolSize(2)
                                                                 .minPoolSize(0)
                                                                 .evictionPolicy(SimpleObjectPoolConfig.EvictionPolicy.NONE)
                                                                 .testWhileIdle(true)
                                                                 .objEvictionTimeout(Duration.ofHours(1))
                                                                 .build(), factory)) {
      assertThat(pool.addObjects(2)).isEqualTo(2);
      TestPoolObject valid   = createdObjects.get(0);
      TestPoolObject invalid = createdObjects.get(1);

      pool.evict();

      assertThat(invalid.isDestroyed()).isTrue();
      assertThat(valid.isDestroyed()).isFalse();
      assertThat(pool.idleObjectCount()).isEqualTo(1);
      assertThat(calls).doesNotContain("passivate " + invalid.seq());
      assertThat(calls).containsSubsequence("activate " + invalid.seq(), "validate " + invalid.seq(), "destroy " + invalid.seq());
      assertThat(calls).containsSubsequence("activate " + valid.seq(), "validate " + valid.seq(), "passivate " + valid.seq());
    }
  }

  @Test
  void oldestFirstEvictionOrdersByCreationIdWithinSameMillisecond() {
    var createdOrder   = new ArrayList<TestPoolObject>();
    var validatedOrder = new ArrayList<TestPoolObject>();
    var factory = new GatedFactory() {
      @Override
      public TestPoolObject createObject() {
        TestPoolObject obj = super.createObject();
        createdOrder.add(obj);
        return obj;
      }

      @Override
      public boolean isObjectValid(TestPoolObject obj) {
        validatedOrder.add(obj);
        return true;
      }
    };

    // LIFO stores newly added objects in reverse creation order; sorting by monotonic id still
    // visits the oldest objects first even when all of them share the same millisecond timestamp.
    try (var pool = new SimpleObjectPool<>(SimpleObjectPoolConfig.builder()
                                                                 .maxPoolSize(16)
                                                                 .minPoolSize(0)
                                                                 .lifo(true)
                                                                 .evictionPolicy(SimpleObjectPoolConfig.EvictionPolicy.OLDEST_FIRST)
                                                                 .testWhileIdle(true)
                                                                 .objEvictionTimeout(Duration.ofHours(1))
                                                                 .durationBetweenEvictionsRuns(Duration.ofHours(1))
                                                                 .build(), factory)) {
      assertThat(pool.addObjects(16)).isEqualTo(16);
      pool.evict();
      assertThat(validatedOrder).containsExactlyElementsOf(createdOrder);
    }
  }
}
