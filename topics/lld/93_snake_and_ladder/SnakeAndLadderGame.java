import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class SnakeAndLadderGame {

    // ==================== Enums & Exceptions ====================

    public enum JumpType {
        SNAKE, LADDER
    }

    public enum GameStatus {
        IN_PROGRESS, FINISHED
    }

    public static class InvalidBoardConfigurationException extends RuntimeException {
        public InvalidBoardConfigurationException(String message) {
            super(message);
        }
    }

    public static class InvalidGameStateException extends RuntimeException {
        public InvalidGameStateException(String message) {
            super(message);
        }
    }

    // ==================== Jump Entities & Board ====================

    public static abstract class JumpEntity {
        private final int start;
        private final int end;
        private final JumpType type;

        protected JumpEntity(int start, int end, JumpType type) {
            this.start = start;
            this.end = end;
            this.type = Objects.requireNonNull(type);
        }

        public int getStart() { return start; }
        public int getEnd() { return end; }
        public JumpType getType() { return type; }

        @Override
        public String toString() {
            return type + "(" + start + "->" + end + ")";
        }
    }

    public static class Snake extends JumpEntity {
        public Snake(int head, int tail) {
            super(head, tail, JumpType.SNAKE);
            if (head <= tail) {
                throw new InvalidBoardConfigurationException(
                        "Snake head (" + head + ") must be strictly greater than tail (" + tail + ")");
            }
        }
    }

    public static class Ladder extends JumpEntity {
        public Ladder(int bottom, int top) {
            super(bottom, top, JumpType.LADDER);
            if (bottom >= top) {
                throw new InvalidBoardConfigurationException(
                        "Ladder bottom (" + bottom + ") must be strictly less than top (" + top + ")");
            }
        }
    }

    public static final class Board {
        private final int size;
        private final Map<Integer, JumpEntity> jumps;

        private Board(int size, Map<Integer, JumpEntity> jumps) {
            this.size = size;
            this.jumps = Collections.unmodifiableMap(new HashMap<>(jumps));
        }

        public int getSize() { return size; }
        public Map<Integer, JumpEntity> getJumps() { return jumps; }

        public List<JumpEntity> resolveJumps(int position) {
            List<JumpEntity> triggered = new ArrayList<>();
            int curr = position;
            while (jumps.containsKey(curr)) {
                JumpEntity jump = jumps.get(curr);
                triggered.add(jump);
                curr = jump.getEnd();
            }
            return triggered;
        }

        public static Builder builder(int size) {
            return new Builder(size);
        }

        public static final class Builder {
            private final int size;
            private final Map<Integer, JumpEntity> jumps = new HashMap<>();

            public Builder(int size) {
                if (size < 10) {
                    throw new InvalidBoardConfigurationException("Board size must be at least 10");
                }
                this.size = size;
            }

            public Builder addSnake(int head, int tail) {
                return addJump(new Snake(head, tail));
            }

            public Builder addLadder(int bottom, int top) {
                return addJump(new Ladder(bottom, top));
            }

            public Builder addJump(JumpEntity jump) {
                Objects.requireNonNull(jump);
                if (jump.getStart() < 1 || jump.getStart() >= size) {
                    throw new InvalidBoardConfigurationException(
                            "Jump start " + jump.getStart() + " must be in [1, " + (size - 1) + "]");
                }
                if (jump.getEnd() < 1 || jump.getEnd() > size) {
                    throw new InvalidBoardConfigurationException(
                            "Jump end " + jump.getEnd() + " must be in [1, " + size + "]");
                }
                if (jumps.containsKey(jump.getStart())) {
                    throw new InvalidBoardConfigurationException(
                            "Duplicate jump starting at cell " + jump.getStart());
                }
                jumps.put(jump.getStart(), jump);
                return this;
            }

            public Board build() {
                validateCycleFree();
                return new Board(size, jumps);
            }

            private void validateCycleFree() {
                // 0 = unvisited, 1 = visiting, 2 = visited
                Map<Integer, Integer> state = new HashMap<>();
                for (Integer start : jumps.keySet()) {
                    if (state.getOrDefault(start, 0) == 0) {
                        int curr = start;
                        List<Integer> path = new ArrayList<>();
                        while (jumps.containsKey(curr)) {
                            int st = state.getOrDefault(curr, 0);
                            if (st == 1) {
                                throw new InvalidBoardConfigurationException(
                                        "Cycle detected in board jumps involving cell " + curr);
                            }
                            if (st == 2) {
                                break;
                            }
                            state.put(curr, 1);
                            path.add(curr);
                            curr = jumps.get(curr).getEnd();
                        }
                        for (Integer node : path) {
                            state.put(node, 2);
                        }
                    }
                }
            }
        }
    }

    // ==================== Strategy Pattern: Dice, WinRule, TurnPolicy ====================

    public interface DiceStrategy {
        int roll();
        int bonusTriggerValue();
    }

    public static class StandardDice implements DiceStrategy {
        private final int sides;

        public StandardDice() {
            this(6);
        }

        public StandardDice(int sides) {
            if (sides < 2) {
                throw new IllegalArgumentException("Dice must have at least 2 sides");
            }
            this.sides = sides;
        }

        @Override
        public int roll() {
            return ThreadLocalRandom.current().nextInt(1, sides + 1);
        }

        @Override
        public int bonusTriggerValue() {
            return sides;
        }
    }

    public static class MultiDice implements DiceStrategy {
        private final int diceCount;
        private final int sidesPerDie;

        public MultiDice(int diceCount, int sidesPerDie) {
            if (diceCount < 1 || sidesPerDie < 2) {
                throw new IllegalArgumentException("Invalid multi-dice config");
            }
            this.diceCount = diceCount;
            this.sidesPerDie = sidesPerDie;
        }

        @Override
        public int roll() {
            int sum = 0;
            for (int i = 0; i < diceCount; i++) {
                sum += ThreadLocalRandom.current().nextInt(1, sidesPerDie + 1);
            }
            return sum;
        }

        @Override
        public int bonusTriggerValue() {
            return diceCount * sidesPerDie;
        }
    }

    /**
     * Deterministic cyclic/sequential dice for repeatable testing.
     */
    public static class LoadedSequenceDice implements DiceStrategy {
        private final List<Integer> sequence;
        private final int bonusValue;
        private int index = 0;

        public LoadedSequenceDice(List<Integer> sequence) {
            this(sequence, 6);
        }

        public LoadedSequenceDice(List<Integer> sequence, int bonusValue) {
            if (sequence == null || sequence.isEmpty()) {
                throw new IllegalArgumentException("Sequence cannot be empty");
            }
            this.sequence = List.copyOf(sequence);
            this.bonusValue = bonusValue;
        }

        @Override
        public synchronized int roll() {
            int val = sequence.get(index % sequence.size());
            index++;
            return val;
        }

        @Override
        public int bonusTriggerValue() {
            return bonusValue;
        }
    }

    public interface WinRuleStrategy {
        int resolveTarget(int currentPosition, int roll, int boardSize);
        boolean isWinningPosition(int position, int boardSize);
    }

    public static class ExactRollWinRule implements WinRuleStrategy {
        @Override
        public int resolveTarget(int currentPosition, int roll, int boardSize) {
            int candidate = currentPosition + roll;
            return candidate > boardSize ? currentPosition : candidate;
        }

        @Override
        public boolean isWinningPosition(int position, int boardSize) {
            return position == boardSize;
        }
    }

    public static class OvershootAllowedWinRule implements WinRuleStrategy {
        @Override
        public int resolveTarget(int currentPosition, int roll, int boardSize) {
            return Math.min(boardSize, currentPosition + roll);
        }

        @Override
        public boolean isWinningPosition(int position, int boardSize) {
            return position >= boardSize;
        }
    }

    public record TurnOutcome(boolean extraTurn, boolean streakForfeited) { }

    public interface TurnPolicy {
        TurnOutcome evaluate(int roll, int bonusValue, int consecutiveBonusCount, boolean won);
    }

    public static class StandardTurnPolicy implements TurnPolicy {
        @Override
        public TurnOutcome evaluate(int roll, int bonusValue, int consecutiveBonusCount, boolean won) {
            return new TurnOutcome(false, false);
        }
    }

    /**
     * Rolling bonusValue (e.g. 6) grants an extra turn; 3 consecutive 6s forfeits turn and reverts streak.
     */
    public static class ExtraTurnOnSixTurnPolicy implements TurnPolicy {
        private final int maxConsecutive;

        public ExtraTurnOnSixTurnPolicy() {
            this(3);
        }

        public ExtraTurnOnSixTurnPolicy(int maxConsecutive) {
            this.maxConsecutive = maxConsecutive;
        }

        @Override
        public TurnOutcome evaluate(int roll, int bonusValue, int consecutiveBonusCount, boolean won) {
            if (won) {
                return new TurnOutcome(false, false);
            }
            if (roll == bonusValue) {
                if (consecutiveBonusCount >= maxConsecutive) {
                    return new TurnOutcome(false, true);
                }
                return new TurnOutcome(true, false);
            }
            return new TurnOutcome(false, false);
        }
    }

    // ==================== Player, MoveRecord & GameSession ====================

    public static final class Player {
        private final String playerId;
        private final String name;
        private int position = 0;

        public Player(String playerId, String name) {
            this.playerId = Objects.requireNonNull(playerId);
            this.name = Objects.requireNonNull(name);
        }

        public String getPlayerId() { return playerId; }
        public String getName() { return name; }
        public int getPosition() { return position; }
        void setPosition(int position) { this.position = position; }
    }

    public record MoveRecord(
            int turnNumber,
            String playerId,
            int rollValue,
            int fromPosition,
            int landingPositionBeforeJump,
            int finalPosition,
            List<JumpEntity> jumpsTriggered,
            boolean extraTurnGranted,
            boolean streakForfeited,
            boolean winningMove) { }

    public static class GameSession {
        private final String gameId;
        private final Board board;
        private final List<Player> players;
        private final DiceStrategy diceStrategy;
        private final WinRuleStrategy winRule;
        private final TurnPolicy turnPolicy;

        private GameStatus status = GameStatus.IN_PROGRESS;
        private Player winner;
        private int currentPlayerIdx = 0;
        private int consecutiveBonusCount = 0;
        private int streakStartPosition = 0;
        private int turnCounter = 0;
        private final List<MoveRecord> history = new ArrayList<>();
        private final ReentrantLock lock = new ReentrantLock();

        public GameSession(
                String gameId,
                Board board,
                List<Player> players,
                DiceStrategy diceStrategy,
                WinRuleStrategy winRule,
                TurnPolicy turnPolicy) {
            this.gameId = Objects.requireNonNull(gameId);
            this.board = Objects.requireNonNull(board);
            if (players == null || players.size() < 2) {
                throw new IllegalArgumentException("At least 2 players are required");
            }
            this.players = List.copyOf(players);
            this.diceStrategy = Objects.requireNonNull(diceStrategy);
            this.winRule = Objects.requireNonNull(winRule);
            this.turnPolicy = Objects.requireNonNull(turnPolicy);
            this.streakStartPosition = this.players.get(0).getPosition();
        }

        public String getGameId() { return gameId; }

        public GameStatus getStatus() {
            lock.lock();
            try { return status; } finally { lock.unlock(); }
        }

        public Player getWinner() {
            lock.lock();
            try { return winner; } finally { lock.unlock(); }
        }

        public Player getCurrentPlayer() {
            lock.lock();
            try { return players.get(currentPlayerIdx); } finally { lock.unlock(); }
        }

        public List<MoveRecord> getHistorySnapshot() {
            lock.lock();
            try { return List.copyOf(history); } finally { lock.unlock(); }
        }

        public MoveRecord playNextTurn() {
            lock.lock();
            try {
                if (status == GameStatus.FINISHED) {
                    throw new InvalidGameStateException("Game " + gameId + " has already finished");
                }

                Player player = players.get(currentPlayerIdx);
                int fromPos = player.getPosition();
                if (consecutiveBonusCount == 0) {
                    streakStartPosition = fromPos;
                }

                int roll = diceStrategy.roll();
                int bonusTrigger = diceStrategy.bonusTriggerValue();
                int newBonusCount = (roll == bonusTrigger) ? consecutiveBonusCount + 1 : 0;

                // Evaluate if 3 consecutive 6s forfeit before applying move or after checking streak
                TurnOutcome preCheck = turnPolicy.evaluate(roll, bonusTrigger, newBonusCount, false);
                if (preCheck.streakForfeited()) {
                    player.setPosition(streakStartPosition);
                    turnCounter++;
                    MoveRecord record = new MoveRecord(
                            turnCounter, player.getPlayerId(), roll, fromPos, fromPos,
                            streakStartPosition, List.of(), false, true, false);
                    history.add(record);
                    advanceTurn();
                    return record;
                }

                int targetBeforeJump = winRule.resolveTarget(fromPos, roll, board.getSize());
                List<JumpEntity> jumps = List.of();
                int finalPos = targetBeforeJump;
                if (targetBeforeJump != fromPos) {
                    jumps = board.resolveJumps(targetBeforeJump);
                    if (!jumps.isEmpty()) {
                        finalPos = jumps.get(jumps.size() - 1).getEnd();
                    }
                }

                player.setPosition(finalPos);
                boolean won = winRule.isWinningPosition(finalPos, board.getSize());
                TurnOutcome outcome = turnPolicy.evaluate(roll, bonusTrigger, newBonusCount, won);

                turnCounter++;
                MoveRecord record = new MoveRecord(
                        turnCounter, player.getPlayerId(), roll, fromPos, targetBeforeJump,
                        finalPos, jumps, outcome.extraTurn(), false, won);
                history.add(record);

                if (won) {
                    status = GameStatus.FINISHED;
                    winner = player;
                } else if (outcome.extraTurn()) {
                    consecutiveBonusCount = newBonusCount;
                } else {
                    advanceTurn();
                }

                return record;
            } finally {
                lock.unlock();
            }
        }

        private void advanceTurn() {
            consecutiveBonusCount = 0;
            currentPlayerIdx = (currentPlayerIdx + 1) % players.size();
            streakStartPosition = players.get(currentPlayerIdx).getPosition();
        }

        public Player playToCompletion(int maxTurns) {
            for (int i = 0; i < maxTurns; i++) {
                lock.lock();
                try {
                    if (status == GameStatus.FINISHED) {
                        return winner;
                    }
                } finally {
                    lock.unlock();
                }
                playNextTurn();
            }
            throw new IllegalStateException("Game did not finish within " + maxTurns + " turns");
        }
    }

    public static class SnakeAndLadderGameManager {
        private final Map<String, GameSession> sessions = new ConcurrentHashMap<>();

        public GameSession createGame(
                Board board,
                List<Player> players,
                DiceStrategy diceStrategy,
                WinRuleStrategy winRule,
                TurnPolicy turnPolicy) {
            String id = "SAL-" + UUID.randomUUID().toString().substring(0, 8);
            GameSession session = new GameSession(id, board, players, diceStrategy, winRule, turnPolicy);
            sessions.put(id, session);
            return session;
        }

        public GameSession getGame(String gameId) {
            GameSession s = sessions.get(gameId);
            if (s == null) {
                throw new IllegalArgumentException("Unknown gameId: " + gameId);
            }
            return s;
        }

        public int activeOrTotalCount() {
            return sessions.size();
        }
    }

    // ==================== Self-Test Suite ====================

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("FAILED: " + msg);
        }
    }

    private static Board buildSampleBoard30() {
        return Board.builder(30)
                .addLadder(3, 14)
                .addLadder(8, 22)
                .addSnake(17, 5)
                .addSnake(27, 10)
                .build();
    }

    public static void main(String[] args) throws Exception {
        testBoardValidationAndCycleDetection();
        testDeterministicGameWithExactRollAndJumps();
        testOvershootAllowedWinRuleAndMultiDice();
        testExtraTurnAndThreeConsecutiveSixesRule();
        testMultiGameAndSharedSessionConcurrency();
        System.out.println("ALL SnakeAndLadderGame TESTS PASSED!");
    }

    private static void testBoardValidationAndCycleDetection() {
        // Direct 2-cycle: 10->20 ladder, 20->10 snake
        boolean twoCycleThrew = false;
        try {
            Board.builder(30).addLadder(10, 20).addSnake(20, 10).build();
        } catch (InvalidBoardConfigurationException e) {
            twoCycleThrew = true;
        }
        check(twoCycleThrew, "2-cycle must be rejected");

        // 3-node indirect cycle: 5->15, 15->25, 25->5
        boolean threeCycleThrew = false;
        try {
            Board.builder(30).addLadder(5, 15).addLadder(15, 25).addSnake(25, 5).build();
        } catch (InvalidBoardConfigurationException e) {
            threeCycleThrew = true;
        }
        check(threeCycleThrew, "3-cycle must be rejected");

        // Duplicate start cell
        boolean dupThrew = false;
        try {
            Board.builder(30).addLadder(4, 10).addLadder(4, 20).build();
        } catch (InvalidBoardConfigurationException e) {
            dupThrew = true;
        }
        check(dupThrew, "Duplicate jump start must be rejected");

        // Snake head on winning square
        boolean headOnWinThrew = false;
        try {
            Board.builder(30).addSnake(30, 5).build();
        } catch (InvalidBoardConfigurationException e) {
            headOnWinThrew = true;
        }
        check(headOnWinThrew, "Jump starting on win cell must be rejected");
    }

    private static void testDeterministicGameWithExactRollAndJumps() {
        Board board = buildSampleBoard30();
        Player p1 = new Player("P1", "Alice");
        Player p2 = new Player("P2", "Bob");
        // P1 rolls 3 -> ladder 3->14; P2 rolls 5 -> 5
        // P1 rolls 3 -> 17 -> snake 17->5; P2 rolls 3 -> 8 -> ladder 8->22
        // P1 rolls 2 -> 7; P2 rolls 6 -> 28
        // P1 rolls 1 -> 8 -> ladder 8->22; P2 rolls 5 (overshoot 28+5=33>30, stays at 28!)
        // P1 rolls 4 -> 26; P2 rolls 2 -> 30 (WINS!)
        LoadedSequenceDice dice = new LoadedSequenceDice(List.of(3, 5, 3, 3, 2, 6, 1, 5, 4, 2));
        GameSession game = new GameSession(
                "G1", board, List.of(p1, p2), dice,
                new ExactRollWinRule(), new StandardTurnPolicy());

        MoveRecord m1 = game.playNextTurn();
        check(m1.finalPosition() == 14 && m1.jumpsTriggered().size() == 1, "P1 climbs ladder 3->14");
        game.playNextTurn(); // P2 -> 5
        MoveRecord m3 = game.playNextTurn();
        check(m3.finalPosition() == 5, "P1 slides snake 17->5");
        game.playNextTurn(); // P2 -> 8 -> 22
        check(p2.getPosition() == 22, "P2 climbs ladder 8->22");
        game.playNextTurn(); // P1 -> 7
        game.playNextTurn(); // P2 -> 28
        game.playNextTurn(); // P1 -> 8 -> 22
        MoveRecord overshoot = game.playNextTurn();
        check(overshoot.finalPosition() == 28, "P2 overshoot must remain at 28");
        game.playNextTurn(); // P1 -> 26
        MoveRecord winMove = game.playNextTurn();
        check(winMove.winningMove() && winMove.finalPosition() == 30, "P2 exact roll 2 wins at 30");
        check(game.getStatus() == GameStatus.FINISHED, "Game should be FINISHED");
        check(game.getWinner() == p2, "Winner should be P2");
    }

    private static void testOvershootAllowedWinRuleAndMultiDice() {
        Board board = Board.builder(20).addLadder(2, 16).build();
        Player p1 = new Player("P1", "A");
        Player p2 = new Player("P2", "B");
        LoadedSequenceDice dice = new LoadedSequenceDice(List.of(2, 1, 6));
        GameSession game = new GameSession(
                "G2", board, List.of(p1, p2), dice,
                new OvershootAllowedWinRule(), new StandardTurnPolicy());

        game.playNextTurn(); // P1 -> 2 -> 16
        game.playNextTurn(); // P2 -> 1
        MoveRecord win = game.playNextTurn(); // P1 rolls 6 -> 16+6=22 clamped to 20 -> wins
        check(win.winningMove() && win.finalPosition() == 20, "OvershootAllowedWinRule clamps to 20 and wins");

        // MultiDice roll range check
        MultiDice twoDice = new MultiDice(2, 6);
        for (int i = 0; i < 50; i++) {
            int val = twoDice.roll();
            check(val >= 2 && val <= 12, "2d6 roll out of range: " + val);
        }
    }

    private static void testExtraTurnAndThreeConsecutiveSixesRule() {
        Board board = Board.builder(50).build();
        Player p1 = new Player("P1", "Alice");
        Player p2 = new Player("P2", "Bob");
        // P1 moves to 4 first, then P2 moves to 2.
        // Next turn: P1 rolls 6 (pos 10, extra turn), 6 (pos 16, extra turn), 6 (3rd 6 -> forfeited, reverts to 4!)
        // Next turn must be P2!
        LoadedSequenceDice dice = new LoadedSequenceDice(List.of(4, 2, 6, 6, 6, 3));
        GameSession game = new GameSession(
                "G3", board, List.of(p1, p2), dice,
                new ExactRollWinRule(), new ExtraTurnOnSixTurnPolicy(3));

        game.playNextTurn(); // P1 -> 4
        game.playNextTurn(); // P2 -> 2
        MoveRecord six1 = game.playNextTurn();
        check(six1.extraTurnGranted() && p1.getPosition() == 10 && game.getCurrentPlayer() == p1,
                "1st six grants extra turn");
        MoveRecord six2 = game.playNextTurn();
        check(six2.extraTurnGranted() && p1.getPosition() == 16 && game.getCurrentPlayer() == p1,
                "2nd six grants extra turn");
        MoveRecord six3 = game.playNextTurn();
        check(six3.streakForfeited() && !six3.extraTurnGranted(), "3rd consecutive six forfeits turn");
        check(p1.getPosition() == 4, "3rd six reverts P1 back to pre-streak position 4, got " + p1.getPosition());
        check(game.getCurrentPlayer() == p2, "Turn must pass to P2 after forfeit");
        MoveRecord p2Next = game.playNextTurn();
        check(p2Next.playerId().equals("P2") && p2.getPosition() == 5, "P2 moves 2 -> 5");
    }

    private static void testMultiGameAndSharedSessionConcurrency() throws Exception {
        SnakeAndLadderGameManager manager = new SnakeAndLadderGameManager();
        Board board = Board.builder(100)
                .addLadder(4, 25).addLadder(13, 46).addLadder(33, 49).addLadder(42, 63).addLadder(50, 69)
                .addLadder(62, 81).addLadder(74, 92)
                .addSnake(27, 5).addSnake(40, 3).addSnake(43, 18).addSnake(54, 31).addSnake(66, 45)
                .addSnake(76, 58).addSnake(89, 53).addSnake(99, 41)
                .build();

        // 1. Run 10 independent full games concurrently via manager
        int gameCount = 10;
        ExecutorService pool = Executors.newFixedThreadPool(gameCount);
        List<Future<Player>> results = new ArrayList<>();
        for (int i = 0; i < gameCount; i++) {
            GameSession s = manager.createGame(
                    board,
                    List.of(new Player("A", "Alice"), new Player("B", "Bob"), new Player("C", "Carol")),
                    new StandardDice(),
                    new ExactRollWinRule(),
                    new ExtraTurnOnSixTurnPolicy());
            results.add(pool.submit(() -> s.playToCompletion(5000)));
        }
        for (Future<Player> f : results) {
            Player winner = f.get(10, TimeUnit.SECONDS);
            check(winner != null && winner.getPosition() == 100, "Every concurrent game must finish at 100");
        }
        check(manager.activeOrTotalCount() == gameCount, "Manager should track all 10 games");

        // 2. Multiple threads calling playNextTurn concurrently on a single shared GameSession
        GameSession shared = manager.createGame(
                board,
                List.of(new Player("P1", "One"), new Player("P2", "Two")),
                new StandardDice(),
                new OvershootAllowedWinRule(),
                new StandardTurnPolicy());
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger validMoves = new AtomicInteger();
        List<Future<?>> sharedFutures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            sharedFutures.add(pool.submit(() -> {
                start.await();
                while (shared.getStatus() == GameStatus.IN_PROGRESS) {
                    try {
                        shared.playNextTurn();
                        validMoves.incrementAndGet();
                    } catch (InvalidGameStateException finished) {
                        break;
                    }
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : sharedFutures) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdown();

        check(shared.getStatus() == GameStatus.FINISHED, "Shared game must finish cleanly");
        check(shared.getHistorySnapshot().size() == validMoves.get(),
                "History size must exactly match successful turn count");
    }
}
