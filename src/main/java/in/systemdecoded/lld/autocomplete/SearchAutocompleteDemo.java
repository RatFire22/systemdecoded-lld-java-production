package in.systemdecoded.lld.autocomplete;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

record Suggestion(String term, long frequency) {}

interface RankingStrategy {
    Comparator<Suggestion> comparator();
}

final class FrequencyLexicalRanking implements RankingStrategy {
    @Override
    public Comparator<Suggestion> comparator() {
        return Comparator.comparingLong(Suggestion::frequency)
                .reversed()
                .thenComparing(Suggestion::term);
    }
}

// Lock-free O(L) reads via ConcurrentHashMap + volatile immutable topK snapshots.
// O(L * K log K) writes via bounded per-node topK (no per-node full term maps).
final class SearchAutocomplete {
    private static final int MAX_TERM_LENGTH = 100;

    private static final class TrieNode {
        final ConcurrentHashMap<Character, TrieNode> children = new ConcurrentHashMap<>();
        volatile List<Suggestion> topK = List.of();
    }

    private final TrieNode root = new TrieNode();
    private final Map<String, Long> termFreqs = new HashMap<>(); // Guarded by writeLock
    private final ReentrantLock writeLock = new ReentrantLock();
    private final int maxSuggestions;
    private final Comparator<Suggestion> comparator;

    SearchAutocomplete(int maxSuggestions, RankingStrategy rankingStrategy) {
        if (maxSuggestions <= 0) throw new IllegalArgumentException("maxSuggestions must be > 0");
        this.maxSuggestions = maxSuggestions;
        this.comparator = Objects.requireNonNull(rankingStrategy).comparator();
    }

    void recordQuery(String rawTerm, long weight) {
        if (rawTerm == null || weight <= 0) {
            throw new IllegalArgumentException("Term must be non-null and weight > 0");
        }
        String term = rawTerm.trim().toLowerCase(Locale.ROOT);
        if (term.isEmpty() || term.length() > MAX_TERM_LENGTH) {
            throw new IllegalArgumentException("Term length must be in [1, " + MAX_TERM_LENGTH + "]");
        }

        writeLock.lock();
        try {
            long updatedFreq = termFreqs.merge(term, weight, Long::sum);
            Suggestion updated = new Suggestion(term, updatedFreq);

            TrieNode curr = root;
            updateTopK(curr, updated); // Supports suggest("") for global trending queries
            for (int i = 0; i < term.length(); i++) {
                curr = curr.children.computeIfAbsent(term.charAt(i), c -> new TrieNode());
                updateTopK(curr, updated);
            }
        } finally {
            writeLock.unlock();
        }
    }

    // 100% lock-free read: O(prefix.length), zero allocations, zero reader/writer blocking
    List<Suggestion> suggest(String rawPrefix) {
        if (rawPrefix == null) throw new IllegalArgumentException("prefix must not be null");
        String prefix = rawPrefix.trim().toLowerCase(Locale.ROOT);

        TrieNode curr = root;
        for (int i = 0; i < prefix.length(); i++) {
            curr = curr.children.get(prefix.charAt(i));
            if (curr == null) {
                return List.of();
            }
        }
        return curr.topK;
    }

    // Bounded O(K log K) update on a tiny list (K ~ 5-10)
    private void updateTopK(TrieNode node, Suggestion updated) {
        List<Suggestion> current = node.topK;
        List<Suggestion> next = new ArrayList<>(current.size() + 1);
        for (Suggestion s : current) {
            if (!s.term().equals(updated.term())) {
                next.add(s);
            }
        }
        next.add(updated);
        next.sort(comparator);
        if (next.size() > maxSuggestions) {
            next = next.subList(0, maxSuggestions);
        }
        node.topK = List.copyOf(next); // Volatile write safely publishes immutable snapshot
    }
}
