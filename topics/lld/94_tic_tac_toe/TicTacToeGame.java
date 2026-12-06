import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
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

public class TicTacToeGame {

    // ==================== Enums & Exceptions ====================

    public enum Symbol {
        X(0), O(1), EMPTY(-1);

        private final int playerIndex;

        Symbol(int playerIndex) {
            this.playerIndex = playerIndex;
        }

        public int getPlayerIndex() {
            return playerIndex;
        }

        public Symbol opposite() {
            if (this == X) return O;
            if (this == O) return X;
            return EMPTY;
        }
    }

    public enum PlayerType {
        HUMAN, BOT
    }

    public enum GameStatus {
        IN_PROGRESS, WON, DRAW
    }

    public static class InvalidMoveException extends RuntimeException {
        public InvalidMoveException(String message) {
            super(message);
        }
    }

    public static class InvalidGameStateException extends RuntimeException {
        public InvalidGameStateException(String message) {
            super(message);
        }
    }

    // ==================== Value Objects & Read-Only View ====================

    public record Position(int row, int col) { }

    public record MoveOutcome(
            Position position,
            Symbol symbol,
            GameStatus status,
            Player winner,
            Player nextPlayer) { }

    /**
     * Interface Segregation: read-only board view exposed to BotMoveStrategy.
     */
    public interface BoardView {
        int getSize();
        Symbol getCell(int row, int col);
        boolean wouldWinIfPlaced(int row, int col, Symbol symbol);
    }

    // ==================== Bot Strategy Pattern ====================

    public interface BotMoveStrategy {
        Position chooseMove(BoardView board, Symbol botSymbol, Symbol opponentSymbol);
    }

    public static class RandomBotStrategy implements BotMoveStrategy {
        @Override
        public Position chooseMove(BoardView board, Symbol botSymbol, Symbol opponentSymbol) {
            int n = board.getSize();
            List<Position> empty = new ArrayList<>();
            for (int r = 0; r < n; r++) {
                for (int c = 0; c < n; c++) {
                    if (board.getCell(r, c) == Symbol.EMPTY) {
                        empty.add(new Position(r, c));
                    }
                }
            }
            if (empty.isEmpty()) {
                throw new InvalidGameStateException("No empty cells left for bot move");
            }
            return empty.get(ThreadLocalRandom.current().nextInt(empty.size()));
        }
    }

    /**
     * Heuristic N x N Bot:
     * 1) Take immediate winning move
     * 2) Block opponent's immediate winning threat
     * 3) Take center (for odd N) or corners
     * 4) Take first available cell
     */
    public static class SmartWinningBlockingBotStrategy implements BotMoveStrategy {
        @Override
        public Position chooseMove(BoardView board, Symbol botSymbol, Symbol opponentSymbol) {
            int n = board.getSize();
            List<Position> empty = new ArrayList<>();
            for (int r = 0; r < n; r++) {
                for (int c = 0; c < n; c++) {
                    if (board.getCell(r, c) == Symbol.EMPTY) {
                        empty.add(new Position(r, c));
                    }
                }
            }
            if (empty.isEmpty()) {
                throw new InvalidGameStateException("No empty cells left for bot move");
            }

            // 1. Immediate win
            for (Position pos : empty) {
                if (board.wouldWinIfPlaced(pos.row(), pos.col(), botSymbol)) {
                    return pos;
                }
            }
            // 2. Immediate block
            for (Position pos : empty) {
                if (board.wouldWinIfPlaced(pos.row(), pos.col(), opponentSymbol)) {
                    return pos;
                }
            }
            // 3. Center (if odd N)
            if (n % 2 == 1) {
                int mid = n / 2;
                if (board.getCell(mid, mid) == Symbol.EMPTY) {
                    return new Position(mid, mid);
                }
            }
            // 4. Corners
            int[][] corners = {{0, 0}, {0, n - 1}, {n - 1, 0}, {n - 1, n - 1}};
            for (int[] corner : corners) {
                if (board.getCell(corner[0], corner[1]) == Symbol.EMPTY) {
                    return new Position(corner[0], corner[1]);
                }
            }
            // 5. Fallback
            return empty.get(0);
        }
    }

    // ==================== Player & Board ====================

    public static final class Player {
        private final String playerId;
        private final String name;
        private final Symbol symbol;
        private final PlayerType type;
        private final BotMoveStrategy botStrategy;

        private Player(String playerId, String name, Symbol symbol, PlayerType type, BotMoveStrategy botStrategy) {
            this.playerId = Objects.requireNonNull(playerId);
            this.name = Objects.requireNonNull(name);
            if (symbol == null || symbol == Symbol.EMPTY) {
                throw new IllegalArgumentException("Player symbol must be X or O");
            }
            this.symbol = symbol;
            this.type = Objects.requireNonNull(type);
            if (type == PlayerType.BOT && botStrategy == null) {
                throw new IllegalArgumentException("BOT player requires a BotMoveStrategy");
            }
            this.botStrategy = botStrategy;
        }

        public static Player human(String playerId, String name, Symbol symbol) {
            return new Player(playerId, name, symbol, PlayerType.HUMAN, null);
        }

        public static Player bot(String playerId, String name, Symbol symbol, BotMoveStrategy strategy) {
            return new Player(playerId, name, symbol, PlayerType.BOT, strategy);
        }

        public String getPlayerId() { return playerId; }
        public String getName() { return name; }
        public Symbol getSymbol() { return symbol; }
        public PlayerType getType() { return type; }
        public BotMoveStrategy getBotStrategy() { return botStrategy; }
    }

    public static final class Board implements BoardView {
        private final int size;
        private final Symbol[][] grid;
        private final int[][] rowCount;
        private final int[][] colCount;
        private final int[] diagCount = new int[2];
        private final int[] antiDiagCount = new int[2];
        private int moveCount = 0;

        public Board(int size) {
            if (size < 3) {
                throw new IllegalArgumentException("Board size must be >= 3");
            }
            this.size = size;
            this.grid = new Symbol[size][size];
            this.rowCount = new int[2][size];
            this.colCount = new int[2][size];
            for (int r = 0; r < size; r++) {
                for (int c = 0; c < size; c++) {
                    grid[r][c] = Symbol.EMPTY;
                }
            }
        }

        @Override
        public int getSize() {
            return size;
        }

        @Override
        public Symbol getCell(int row, int col) {
            validateBounds(row, col);
            return grid[row][col];
        }

        @Override
        public boolean wouldWinIfPlaced(int row, int col, Symbol symbol) {
            validateBounds(row, col);
            if (symbol == Symbol.EMPTY || grid[row][col] != Symbol.EMPTY) {
                return false;
            }
            int p = symbol.getPlayerIndex();
            return rowCount[p][row] + 1 == size
                    || colCount[p][col] + 1 == size
                    || (row == col && diagCount[p] + 1 == size)
                    || (row + col == size - 1 && antiDiagCount[p] + 1 == size);
        }

        public void validateBounds(int row, int col) {
            if (row < 0 || row >= size || col < 0 || col >= size) {
                throw new InvalidMoveException(
                        "Cell (" + row + ", " + col + ") out of bounds for " + size + "x" + size + " board");
            }
        }

        /**
         * Places symbol in O(1) and returns true if this placement wins the game.
         */
        public boolean place(int row, int col, Symbol symbol) {
            validateBounds(row, col);
            if (symbol == Symbol.EMPTY) {
                throw new IllegalArgumentException("Cannot place EMPTY symbol");
            }
            if (grid[row][col] != Symbol.EMPTY) {
                throw new InvalidMoveException("Cell (" + row + ", " + col + ") is already occupied");
            }
            grid[row][col] = symbol;
            moveCount++;

            int p = symbol.getPlayerIndex();
            rowCount[p][row]++;
            colCount[p][col]++;
            if (row == col) {
                diagCount[p]++;
            }
            if (row + col == size - 1) {
                antiDiagCount[p]++;
            }

            return rowCount[p][row] == size
                    || colCount[p][col] == size
                    || (row == col && diagCount[p] == size)
                    || (row + col == size - 1 && antiDiagCount[p] == size);
        }

        /**
         * Reverses placement in O(1), restoring all incremental counters.
         */
        public void remove(int row, int col, Symbol symbol) {
            validateBounds(row, col);
            if (grid[row][col] != symbol) {
                throw new IllegalStateException("Expected " + symbol + " at (" + row + ", " + col + ")");
            }
            grid[row][col] = Symbol.EMPTY;
            moveCount--;

            int p = symbol.getPlayerIndex();
            rowCount[p][row]--;
            colCount[p][col]--;
            if (row == col) {
                diagCount[p]--;
            }
            if (row + col == size - 1) {
                antiDiagCount[p]--;
            }
        }

        public boolean isFull() {
            return moveCount == size * size;
        }

        public int getMoveCount() {
            return moveCount;
        }
    }

    // ==================== Command Pattern & Session ====================

    private record MoveCommand(
            int row,
            int col,
            Symbol symbol,
            int prevPlayerIdx,
            GameStatus prevStatus) { }

    public static class TicTacToeSession {
        private final String gameId;
        private final Board board;
        private final Player[] players;
        private int currentIdx = 0;
        private GameStatus status = GameStatus.IN_PROGRESS;
        private Player winner;
        private final Deque<MoveCommand> history = new ArrayDeque<>();
        private final ReentrantLock lock = new ReentrantLock();

        public TicTacToeSession(String gameId, int boardSize, Player playerX, Player playerO) {
            this.gameId = Objects.requireNonNull(gameId);
            Objects.requireNonNull(playerX);
            Objects.requireNonNull(playerO);
            if (playerX.getSymbol() == playerO.getSymbol()) {
                throw new IllegalArgumentException("Players must have distinct symbols (X and O)");
            }
            this.board = new Board(boardSize);
            this.players = new Player[]{playerX, playerO};
        }

        public String getGameId() { return gameId; }

        public GameStatus getStatus() {
            lock.lock();
            try { return status; } finally { lock.unlock(); }
        }

        public Player getCurrentPlayer() {
            lock.lock();
            try { return players[currentIdx]; } finally { lock.unlock(); }
        }

        public Player getWinner() {
            lock.lock();
            try { return winner; } finally { lock.unlock(); }
        }

        public Symbol getCell(int row, int col) {
            lock.lock();
            try { return board.getCell(row, col); } finally { lock.unlock(); }
        }

        public int getMoveCount() {
            lock.lock();
            try { return board.getMoveCount(); } finally { lock.unlock(); }
        }

        public MoveOutcome placeMove(Player player, int row, int col) {
            Objects.requireNonNull(player);
            lock.lock();
            try {
                if (status != GameStatus.IN_PROGRESS) {
                    throw new InvalidGameStateException("Game already ended with status " + status);
                }
                Player expected = players[currentIdx];
                if (!expected.getPlayerId().equals(player.getPlayerId())) {
                    throw new InvalidMoveException(
                            "Not " + player.getName() + "'s turn; expected " + expected.getName());
                }
                return applyMoveUnsafe(expected, row, col);
            } finally {
                lock.unlock();
            }
        }

        public MoveOutcome playBotTurn() {
            lock.lock();
            try {
                if (status != GameStatus.IN_PROGRESS) {
                    throw new InvalidGameStateException("Game already ended with status " + status);
                }
                Player bot = players[currentIdx];
                if (bot.getType() != PlayerType.BOT) {
                    throw new InvalidMoveException("Current player " + bot.getName() + " is not a BOT");
                }
                Player opponent = players[1 - currentIdx];
                Position chosen = bot.getBotStrategy().chooseMove(board, bot.getSymbol(), opponent.getSymbol());
                return applyMoveUnsafe(bot, chosen.row(), chosen.col());
            } finally {
                lock.unlock();
            }
        }

        private MoveOutcome applyMoveUnsafe(Player player, int row, int col) {
            GameStatus prevStatus = status;
            int prevIdx = currentIdx;

            boolean won = board.place(row, col, player.getSymbol());
            history.push(new MoveCommand(row, col, player.getSymbol(), prevIdx, prevStatus));

            if (won) {
                status = GameStatus.WON;
                winner = player;
                return new MoveOutcome(new Position(row, col), player.getSymbol(), status, winner, null);
            }
            if (board.isFull()) {
                status = GameStatus.DRAW;
                winner = null;
                return new MoveOutcome(new Position(row, col), player.getSymbol(), status, null, null);
            }

            currentIdx = 1 - currentIdx;
            return new MoveOutcome(
                    new Position(row, col), player.getSymbol(), status, null, players[currentIdx]);
        }

        public void undoLastMove() {
            lock.lock();
            try {
                if (history.isEmpty()) {
                    throw new InvalidGameStateException("No moves to undo");
                }
                MoveCommand cmd = history.pop();
                board.remove(cmd.row(), cmd.col(), cmd.symbol());
                currentIdx = cmd.prevPlayerIdx();
                status = cmd.prevStatus();
                winner = null;
            } finally {
                lock.unlock();
            }
        }
    }

    public static class TicTacToeManager {
        private final Map<String, TicTacToeSession> sessions = new ConcurrentHashMap<>();

        public TicTacToeSession createGame(int boardSize, Player p1, Player p2) {
            String id = "TTT-" + UUID.randomUUID().toString().substring(0, 8);
            TicTacToeSession session = new TicTacToeSession(id, boardSize, p1, p2);
            sessions.put(id, session);
            return session;
        }

        public TicTacToeSession getGame(String gameId) {
            return sessions.get(gameId);
        }
    }

    // ==================== Self-Test Suite ====================

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("FAILED: " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        test3x3WinConditionsRowColDiagAntiDiag();
        test4x4WinAndDraw();
        testDrawAndUndoCounterRestoration();
        testSmartBotWinningAndBlocking();
        testInvalidMoveGuards();
        testConcurrencyAndParallelBotGames();
        System.out.println("ALL TicTacToeGame TESTS PASSED!");
    }

    private static void test3x3WinConditionsRowColDiagAntiDiag() {
        Player p1 = Player.human("1", "Alice", Symbol.X);
        Player p2 = Player.human("2", "Bob", Symbol.O);

        // Anti-diagonal win for X on 3x3: (0,2), (1,1), (2,0)
        TicTacToeSession g1 = new TicTacToeSession("G1", 3, p1, p2);
        g1.placeMove(p1, 0, 2);
        g1.placeMove(p2, 0, 0);
        g1.placeMove(p1, 1, 1);
        g1.placeMove(p2, 0, 1);
        MoveOutcome win = g1.placeMove(p1, 2, 0);
        check(win.status() == GameStatus.WON && win.winner() == p1, "X should win on anti-diagonal");

        // Column win for O on 3x3: col 2
        TicTacToeSession g2 = new TicTacToeSession("G2", 3, p1, p2);
        g2.placeMove(p1, 0, 0);
        g2.placeMove(p2, 0, 2);
        g2.placeMove(p1, 1, 0);
        g2.placeMove(p2, 1, 2);
        g2.placeMove(p1, 2, 1);
        MoveOutcome oWin = g2.placeMove(p2, 2, 2);
        check(oWin.status() == GameStatus.WON && oWin.winner() == p2, "O should win on col 2");
    }

    private static void test4x4WinAndDraw() {
        Player p1 = Player.human("1", "Alice", Symbol.X);
        Player p2 = Player.human("2", "Bob", Symbol.O);
        TicTacToeSession g4 = new TicTacToeSession("G4", 4, p1, p2);

        // Main diagonal win on 4x4: (0,0), (1,1), (2,2), (3,3)
        g4.placeMove(p1, 0, 0);
        g4.placeMove(p2, 0, 1);
        g4.placeMove(p1, 1, 1);
        g4.placeMove(p2, 0, 2);
        g4.placeMove(p1, 2, 2);
        g4.placeMove(p2, 0, 3);
        MoveOutcome win4 = g4.placeMove(p1, 3, 3);
        check(win4.status() == GameStatus.WON && win4.winner() == p1, "4x4 main diagonal win failed");
    }

    private static void testDrawAndUndoCounterRestoration() {
        Player p1 = Player.human("1", "Alice", Symbol.X);
        Player p2 = Player.human("2", "Bob", Symbol.O);
        TicTacToeSession g = new TicTacToeSession("GD", 3, p1, p2);

        // X O X / X O O / O X X -> Draw
        g.placeMove(p1, 0, 0); // X
        g.placeMove(p2, 0, 1); // O
        g.placeMove(p1, 0, 2); // X
        g.placeMove(p2, 1, 1); // O
        g.placeMove(p1, 1, 0); // X
        g.placeMove(p2, 1, 2); // O
        g.placeMove(p1, 2, 1); // X
        g.placeMove(p2, 2, 0); // O
        MoveOutcome draw = g.placeMove(p1, 2, 2); // X -> full board, draw!
        check(draw.status() == GameStatus.DRAW && draw.winner() == null, "Expected DRAW");

        // Undo last move -> IN_PROGRESS, turn back to p1
        g.undoLastMove();
        check(g.getStatus() == GameStatus.IN_PROGRESS, "Undo draw restores IN_PROGRESS");
        check(g.getCurrentPlayer() == p1, "Turn restored to p1");
        check(g.getCell(2, 2) == Symbol.EMPTY, "Cell (2,2) cleared");

        // Also verify counter decrement prevents false win:
        TicTacToeSession gUndo = new TicTacToeSession("GU", 3, p1, p2);
        gUndo.placeMove(p1, 0, 0);
        gUndo.placeMove(p2, 1, 0);
        gUndo.placeMove(p1, 0, 1);
        gUndo.undoLastMove(); // removes X from (0,1); row0 count for X should now be 1, not 2!
        gUndo.placeMove(p1, 2, 2); // X plays elsewhere
        gUndo.placeMove(p2, 1, 1);
        MoveOutcome notWin = gUndo.placeMove(p1, 0, 2); // Only 2 X's in row 0 -> MUST NOT win!
        check(notWin.status() == GameStatus.IN_PROGRESS, "Undone move must not trigger false row win");
    }

    private static void testSmartBotWinningAndBlocking() {
        Player human = Player.human("H", "Human", Symbol.X);
        Player smartBot = Player.bot("B", "SmartBot", Symbol.O, new SmartWinningBlockingBotStrategy());

        // Scenario A: Bot has 2-in-a-row AND Human has 2-in-a-row -> Bot must choose WIN over BLOCK!
        TicTacToeSession g = new TicTacToeSession("SB1", 3, human, smartBot);
        g.placeMove(human, 0, 0);    // X
        g.placeMove(smartBot, 1, 0); // O
        g.placeMove(human, 0, 1);    // X threatens (0,2)
        g.placeMove(smartBot, 1, 1); // O threatens (1,2)
        g.placeMove(human, 2, 0);    // X threatens (2,0)-(0,0) blocked by O at (1,0), still threatens (0,2)
        MoveOutcome botWin = g.playBotTurn(); // O takes (1,2) to win immediately!
        check(botWin.position().equals(new Position(1, 2)) && botWin.status() == GameStatus.WON,
                "SmartBot must prioritize immediate win at (1,2)");

        // Scenario B: Human threatens immediate win, Bot has no win -> Bot must block!
        TicTacToeSession gBlock = new TicTacToeSession("SB2", 3, human, smartBot);
        gBlock.placeMove(human, 0, 0);
        gBlock.placeMove(smartBot, 1, 1);
        gBlock.placeMove(human, 0, 2); // Threatens (0,1)!
        MoveOutcome botBlock = gBlock.playBotTurn();
        check(botBlock.position().equals(new Position(0, 1)),
                "SmartBot must block at (0,1), chose " + botBlock.position());
    }

    private static void testInvalidMoveGuards() {
        Player p1 = Player.human("1", "Alice", Symbol.X);
        Player p2 = Player.human("2", "Bob", Symbol.O);
        TicTacToeSession g = new TicTacToeSession("INV", 3, p1, p2);

        boolean wrongTurn = false;
        try {
            g.placeMove(p2, 0, 0);
        } catch (InvalidMoveException e) {
            wrongTurn = true;
        }
        check(wrongTurn, "Playing out of turn must throw");

        boolean outOfBounds = false;
        try {
            g.placeMove(p1, 3, 0);
        } catch (InvalidMoveException e) {
            outOfBounds = true;
        }
        check(outOfBounds, "Out of bounds must throw");

        g.placeMove(p1, 1, 1);
        boolean occupied = false;
        try {
            g.placeMove(p2, 1, 1);
        } catch (InvalidMoveException e) {
            occupied = true;
        }
        check(occupied, "Occupied cell must throw");
    }

    private static void testConcurrencyAndParallelBotGames() throws Exception {
        // 1. Race condition on single cell
        Player p1 = Player.human("1", "Alice", Symbol.X);
        Player p2 = Player.human("2", "Bob", Symbol.O);
        TicTacToeSession race = new TicTacToeSession("RACE", 3, p1, p2);
        ExecutorService pool = Executors.newFixedThreadPool(10);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger wins = new AtomicInteger();

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            futures.add(pool.submit(() -> {
                start.await();
                try {
                    race.placeMove(p1, 1, 1);
                    wins.incrementAndGet();
                } catch (InvalidMoveException ignored) {
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : futures) {
            f.get(5, TimeUnit.SECONDS);
        }
        check(wins.get() == 1, "Only 1 thread can claim cell (1,1)");

        // 2. Run 8 concurrent 4x4 Bot-vs-Bot games
        TicTacToeManager manager = new TicTacToeManager();
        List<Future<GameStatus>> botGames = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            Player b1 = Player.bot("B1", "SmartX", Symbol.X, new SmartWinningBlockingBotStrategy());
            Player b2 = Player.bot("B2", "RandO", Symbol.O, new RandomBotStrategy());
            TicTacToeSession session = manager.createGame(4, b1, b2);
            botGames.add(pool.submit(() -> {
                while (session.getStatus() == GameStatus.IN_PROGRESS) {
                    session.playBotTurn();
                }
                return session.getStatus();
            }));
        }
        for (Future<GameStatus> f : botGames) {
            GameStatus st = f.get(5, TimeUnit.SECONDS);
            check(st == GameStatus.WON || st == GameStatus.DRAW, "Bot game must end in WON or DRAW");
        }
        pool.shutdown();
    }
}
