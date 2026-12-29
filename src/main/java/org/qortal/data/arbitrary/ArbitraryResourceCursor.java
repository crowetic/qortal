package org.qortal.data.arbitrary;

/**
 * A position in the {@code ArbitraryResourcesCache} table, used to resume a paged walk.
 * <p>
 * The obvious cursor for this table is {@code created_when} alone, but that is not unique:
 * {@code created_when} is the publishing transaction's timestamp, so every resource published
 * in the same transaction/second shares one value. Two failures follow from paging on it alone:
 * <ul>
 *   <li>With {@code created_when < cursor}, every row tied at the page boundary is skipped
 *       permanently - the walk steps over them and can never come back, because the cursor only
 *       ever moves down.</li>
 *   <li>With {@code created_when <= cursor}, a timestamp holding more resources than one page
 *       is re-read forever, and the walk never terminates.</li>
 * </ul>
 * Adding the resource's primary key and service makes the position total, so neither happens:
 * the walk steps over every row exactly once, in a stable order, regardless of how many resources
 * share a timestamp or whether two services share a name and identifier.
 * <p>
 * The comparison is descending in all components, matching the newest-first walk.
 */
public class ArbitraryResourceCursor {

	/**
	 * Sorts after any real name or identifier. Used for the legacy single-value cursor, which has
	 * no tie-breaker and therefore has to start at the top of its timestamp's tie group.
	 */
	private static final String HIGH_SENTINEL = "\uFFFF";
	private static final int HIGH_SERVICE_SENTINEL = Integer.MAX_VALUE;

	/** {@code ArbitraryResourcesCache.created_when} of the last row already walked. */
	public final long created;

	/** {@code ArbitraryResourcesCache.name} of the last row already walked. */
	public final String name;

	/** {@code ArbitraryResourcesCache.identifier} of the last row already walked. */
	public final String identifier;

	/** {@code ArbitraryResourcesCache.service} of the last row already walked. */
	public final int service;

	public ArbitraryResourceCursor(long created, String name, String identifier) {
		this(created, name, identifier, HIGH_SERVICE_SENTINEL);
	}

	public ArbitraryResourceCursor(long created, String name, String identifier, int service) {
		this.created = created;
		this.name = name;
		this.identifier = identifier;
		this.service = service;
	}

	@Override
	public String toString() {
		return String.format("%d|%s|%s|%d", this.created, this.name, this.identifier, this.service);
	}

	/**
	 * Serialises this cursor for persistence.
	 * <p>
	 * The name and identifier are base58-ish strings that cannot contain {@code |}, but they are
	 * still escaped defensively so a malformed row can never produce an ambiguous cursor: an
	 * unreadable cursor is treated as "start from the top", and a silently wrong one would skip
	 * rows instead.
	 */
	public String serialise() {
		return String.format("%d|%s|%s|%d", this.created,
				this.name == null ? "" : this.name.replace("\\", "\\\\").replace("|", "\\|"),
				this.identifier == null ? "" : this.identifier.replace("\\", "\\\\").replace("|", "\\|"),
				this.service);
	}

	/**
	 * Parses a cursor written by {@link #serialise()}.
	 *
	 * @param value the serialised form
	 * @return the cursor, or {@code null} if the value is not a well-formed cursor
	 */
	public static ArbitraryResourceCursor parse(String value) {
		if (value == null) {
			return null;
		}

		String trimmed = value.trim();
		if (trimmed.isEmpty()) {
			return null;
		}

		// Split on unescaped '|' only.
		java.util.List<String> parts = new java.util.ArrayList<>(3);
		StringBuilder current = new StringBuilder();
		boolean escaped = false;
		for (int i = 0; i < trimmed.length(); i++) {
			char c = trimmed.charAt(i);
			if (escaped) {
				current.append(c);
				escaped = false;
			}
			else if (c == '\\') {
				escaped = true;
			}
			else if (c == '|') {
				parts.add(current.toString());
				current.setLength(0);
			}
			else {
				current.append(c);
			}
		}
		parts.add(current.toString());

		// Legacy format: a bare created_when value, written before the cursor needed a tie-breaker.
		// Treat it as "just above every row at that timestamp", so the walk re-reads that one tie
		// group and then continues normally. Re-reading is harmless; the alternative - rejecting
		// the value - would silently restart a multi-hour walk from the top.
		if (parts.size() == 1) {
			try {
				return new ArbitraryResourceCursor(Long.parseLong(parts.get(0)), HIGH_SENTINEL, HIGH_SENTINEL,
						HIGH_SERVICE_SENTINEL);
			} catch (NumberFormatException e) {
				return null;
			}
		}

		if (parts.size() != 3 && parts.size() != 4) {
			return null;
		}

		try {
			long created = Long.parseLong(parts.get(0));
			String name = parts.get(1).isEmpty() ? null : parts.get(1);
			String identifier = parts.get(2).isEmpty() ? null : parts.get(2);
			// Cursors written before the service was included apply to every service at that position.
			int service = parts.size() == 4 ? Integer.parseInt(parts.get(3)) : HIGH_SERVICE_SENTINEL;
			return new ArbitraryResourceCursor(created, name, identifier, service);
		} catch (NumberFormatException e) {
			return null;
		}
	}
}
