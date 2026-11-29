import java.util.ArrayList;
import java.util.List;

public final class Wait {
  private static final long MIB = 1L << 20;
  private static final long SECOND = 1_000_000_000L;

  private static final long PREDICTION_NS = 45 * SECOND;
  private static final long DURATION_NS = 120 * SECOND;

  private static final long CEILING = 512 * MIB;
  private static final long STEP = 8 * MIB;
  private static final int CHUNK = 256 << 10;

  private static final long ALLOCATION_NS = 25_000_000L;
  private static final long HOLD_NS = 1_250_000_000L;

  private static volatile List<byte[]> held;

  private static void sleepUntil(long deadline) throws InterruptedException {
    while (true) {
      long remaining = deadline - System.nanoTime();
      if (remaining <= 0) {
        return;
      }
      Thread.sleep(remaining / 1_000_000L,
          (int) (remaining % 1_000_000L));
    }
  }

  public static void main(String[] args) throws InterruptedException {
    long started = System.nanoTime();
    long predictionEnds = started + PREDICTION_NS;
    long workloadEnds = started + DURATION_NS;

    sleepUntil(predictionEnds);

    long target = Math.min(Runtime.getRuntime().maxMemory() * 3 / 5, CEILING);
    long allocated = 0;
    held = new ArrayList<byte[]>();

    while (allocated < target && System.nanoTime() < workloadEnds) {
      long stageTarget = Math.min(allocated + STEP, target);

      while (allocated < stageTarget && System.nanoTime() < workloadEnds) {
        long nextAllocation = System.nanoTime() + ALLOCATION_NS;
        int size = (int) Math.min(CHUNK, stageTarget - allocated);
        byte[] block = new byte[size];
        for (int offset = 0; offset < size; offset += 4096) {
          block[offset] = 1;
        }
        held.add(block);
        allocated += size;
        sleepUntil(Math.min(nextAllocation, workloadEnds));
      }

      if (allocated < target && System.nanoTime() < workloadEnds) {
        sleepUntil(Math.min(System.nanoTime() + HOLD_NS, workloadEnds));
      }
    }

    sleepUntil(workloadEnds);
  }
}
