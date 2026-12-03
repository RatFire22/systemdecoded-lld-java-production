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

record Suggestion(String term, long frequency) {
    Suggestion {
        if (term == null || term.isBlank()) {
            throw new IllegalArgumentException("term must not be blank");
        }
        if (frequency <= 0) {
            throw new IllegalArgumentException("frequency must be > 0");
        }
    }
}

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

final class SearchAutocomplete {
    static final int MAX_TERM_LENGTH = 100;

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
        if (maxSuggestions <= 0) {
            throw new IllegalArgumentException("maxSuggestions must be > 0");
        }
        RankingStrategy strategy = Objects.requireNonNull(rankingStrategy, "rankingStrategy must not be null");
        Comparator<Suggestion> baseComparator = Objects.requireNonNull(
                strategy.comparator(), "rankingStrategy.comparator() must not be null");
        this.maxSuggestions = maxSuggestions;
        // Guarantee a strict total order even if a custom strategy omits a tie-breaker.
        this.comparator = baseComparator.thenComparing(Suggestion::term);
    }

    void recordQuery(String rawTerm, long weight) {
        if (weight <= 0) {
            throw new IllegalArgumentException("weight must be > 0");
        }
        String term = normalizeTerm(rawTerm);

        writeLock.lock();
        try {
            long updatedFreq = termFreqs.merge(term, weight, SearchAutocomplete::saturatingAdd);
            Suggestion updated = new Suggestion(term, updatedFreq);

            updateTopK(root, updated); // Keeps suggest("") accurate for global top-K
            TrieNode curr = root;
            for (int i = 0; i < term.length(); i++) {
                char ch = term.charAt(i);
                TrieNode next = curr.children.get(ch);
                if (next == null) {
                    next = new TrieNode();
                    // Populate topK before publishing node into ConcurrentHashMap.
                    next.topK = List.of(updated);
                    curr.children.put(ch, next);
                } else {
                    updateTopK(next, updated);
                }
                curr = next;
            }
        } finally {
            writeLock.unlock();
        }
    }

    // 100% lock-free read: O(prefix.length), zero sorting, zero reader/writer blocking.
    List<Suggestion> suggest(String rawPrefix) {
        if (rawPrefix == null) {
            throw new IllegalArgumentException("prefix must not be null");
        }
        String prefix = rawPrefix.toLowerCase(Locale.ROOT);
        if (prefix.length() > MAX_TERM_LENGTH) {
            return List.of();
        }

        TrieNode curr = root;
        for (int i = 0; i < prefix.length(); i++) {
            curr = curr.children.get(prefix.charAt(i));
            if (curr == null) {
                return List.of();
            }
        }
        return curr.topK;
    }

    long getFrequency(String rawTerm) {
        if (rawTerm == null) {
            throw new IllegalArgumentException("term must not be null");
        }
        String term = rawTerm.trim().toLowerCase(Locale.ROOT);
        if (term.isEmpty() || term.length() > MAX_TERM_LENGTH) {
            return 0L;
        }
        writeLock.lock();
        try {
            return termFreqs.getOrDefault(term, 0L);
        } finally {
            writeLock.unlock();
        }
    }

    int vocabularySize() {
        writeLock.lock();
        try {
            return termFreqs.size();
        } finally {
            writeLock.unlock();
        }
    }

    private void updateTopK(TrieNode node, Suggestion updated) {
        List<Suggestion> current = node.topK;
        boolean alreadyPresent = false;
        for (Suggestion s : current) {
            if (s.term().equals(updated.term())) {
                alreadyPresent = true;
                break;
            }
        }

        // Fast path: full cache and non-member cannot displace the current K-th item.
        if (!alreadyPresent
                && current.size() == maxSuggestions
                && comparator.compare(updated, current.get(current.size() - 1)) >= 0) {
            return;
        }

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

        if (!next.equals(current)) {
            node.topK = List.copyOf(next); // Volatile write safely publishes immutable snapshot
        }
    }

    private static String normalizeTerm(String rawTerm) {
        if (rawTerm == null) {
            throw new IllegalArgumentException("term must not be null");
        }
        String term = rawTerm.trim().toLowerCase(Locale.ROOT);
        if (term.isEmpty() || term.length() > MAX_TERM_LENGTH) {
            throw new IllegalArgumentException("Term length must be in [1, " + MAX_TERM_LENGTH + "]");
        }
        return term;
    }

    private static long saturatingAdd(long current, long delta) {
        return (Long.MAX_VALUE - current < delta) ? Long.MAX_VALUE : current + delta;
    }
}
