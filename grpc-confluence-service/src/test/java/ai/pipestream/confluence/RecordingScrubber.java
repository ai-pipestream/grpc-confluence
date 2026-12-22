package ai.pipestream.confluence;

import ai.pipestream.server.TextScan;
import opennlp.tools.util.StringUtil;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.net.URI;

/**
 * Replaces the site, account and credential values of a recording with
 * placeholders. A real value always gets the same placeholder, and once a
 * value has a placeholder it is replaced wherever it appears, so ids in a
 * response still line up with the requests that use them.
 */
final class RecordingScrubber {

    /** The domain of every placeholder host and address. */
    static final String PLACEHOLDER_DOMAIN = "example.invalid";

    /** The length of a UUID in its 8-4-4-4-12 form. */
    private static final int UUID_LENGTH = 36;
    private static final String SITE_SUFFIX = ".atlassian.net";

    /** A scheme name, whitespace and a run of sixteen or more credential characters. */
    static final Finder AUTHORIZATION = eachStart(RecordingScrubber::authorizationEnd);
    /** Three dot-separated runs of token characters, the first starting {@code eyJ}. */
    static final Finder JWT = eachStart(RecordingScrubber::jwtEnd);
    /** An Atlassian API token: {@code AT}, a capital, {@code TT} and eight or more token characters. */
    static final Finder API_TOKEN = eachStart(RecordingScrubber::apiTokenEnd);
    /** A host name under {@code atlassian.net}, in any case. */
    static final Finder SITE = RecordingScrubber::findSite;
    /** A UUID that follows one of the places a cloud id is written; the match ends with the UUID. */
    static final Finder CLOUD_ID = eachStart(RecordingScrubber::cloudIdEnd);
    /** A {@code digits:UUID} account id, or a legacy id of twenty-four lower-case hex digits. */
    static final Finder ACCOUNT_ID = eachStart(RecordingScrubber::accountIdEnd);
    /** An account id as a URL carries it, its colon percent-encoded. */
    static final Finder ENCODED_ACCOUNT_ID = eachStart(RecordingScrubber::encodedAccountIdEnd);
    /** A mailbox, an {@code @} and a host name of two or more labels. */
    static final Finder EMAIL = RecordingScrubber::findEmail;
    /** Thirty-two or more word characters and up to two {@code =} after them. */
    static final Finder OPAQUE = RecordingScrubber::findOpaque;
    /** The text member of an ADF mention in serialized JSON, up to the end of the name after its {@code @}. */
    static final Finder MENTION = eachStart(RecordingScrubber::mentionEnd);

    private static final Set<String> NAME_KEYS = Set.of("displayname", "publicname");
    private static final Set<String> ACCOUNT_KEYS = Set.of("accountid");
    private static final Set<String> CLOUD_KEYS = Set.of("cloudid");
    private static final Set<String> PICTURE_KEYS = Set.of("profilepicture", "avatarurls");
    /** A display name this short is replaced only where it is a display name. */
    private static final int MIN_NAME_LITERAL = 5;

    /** Real value to placeholder, per kind. */
    private final Map<String, Map<String, String>> tables = new LinkedHashMap<>();
    /** Real values replaced wherever they appear. */
    private final Map<String, String> literals = new LinkedHashMap<>();
    private final Set<String> issued = new HashSet<>();

    /** Names the site host (with its port, if any) so that it is replaced like an Atlassian host. */
    void site(String authority) {
        literal(authority, site(authority, true));
    }

    /** Names the Forge app trigger URL of the run; its host and path are replaced. */
    void forgeTrigger(String url) {
        URI trigger = URI.create(url);
        String host = "forge-app." + PLACEHOLDER_DOMAIN;
        String path = "/x1/forge-trigger";
        issued.add(host);
        issued.add(path);
        literal(trigger.getAuthority(), host);
        literal(trigger.getRawPath(), path);
    }

    /** The placeholder of the address another system's recordings share, so the two still join. */
    static final String JOIN_EMAIL = "join-proof@" + PLACEHOLDER_DOMAIN;

    /** Names the address shared with another system's recordings; it becomes {@link #JOIN_EMAIL}. */
    void joinEmail(String email) {
        for (String spelling : new String[] {email, email.toLowerCase(Locale.ROOT)}) {
            tables.computeIfAbsent("email", k -> new LinkedHashMap<>()).putIfAbsent(spelling, JOIN_EMAIL);
            literal(spelling, JOIN_EMAIL);
        }
        issued.add(JOIN_EMAIL);
    }

    /** Names the account email of the run. */
    void email(String email) {
        literal(email, placeholder("email", email, n -> "user-" + n + "@" + PLACEHOLDER_DOMAIN));
    }

    /** Names a credential of the run. */
    void secret(String secret) {
        literal(secret, token(secret));
    }

    /** A copy of {@code node} with every key and string value scrubbed. */
    JsonNode scrub(JsonNode node) {
        return scrub(node, "", false);
    }

    private JsonNode scrub(JsonNode node, String key, boolean picture) {
        if (node instanceof ObjectNode object) {
            ObjectNode out = object.objectNode();
            object.properties().forEach(field -> {
                String name = field.getKey().toLowerCase(Locale.ROOT);
                out.set(scrub(field.getKey()), scrub(field.getValue(), name,
                        picture || PICTURE_KEYS.contains(name)));
            });
            return out;
        }
        if (node instanceof ArrayNode array) {
            ArrayNode out = array.arrayNode();
            array.forEach(element -> out.add(scrub(element, key, picture)));
            return out;
        }
        if (!node.isString()) {
            return node;
        }
        String value = node.asString();
        if (value.isEmpty() || issued.contains(value)) {
            return node;
        }
        if (picture) {
            return StringNode.valueOf(literal(value,
                    placeholder("picture", value, n -> "/avatars/avatar-" + n + ".png")));
        }
        if (NAME_KEYS.contains(key)) {
            String name = placeholder("name", value, n -> "User " + n);
            return StringNode.valueOf(value.length() < MIN_NAME_LITERAL ? name : literal(value, name));
        }
        if (ACCOUNT_KEYS.contains(key)) {
            return StringNode.valueOf(literal(value, account(value)));
        }
        if (CLOUD_KEYS.contains(key)) {
            return StringNode.valueOf(literal(value, cloud(value)));
        }
        return StringNode.valueOf(scrub(value));
    }

    /** {@code text} with every sensitive value in it replaced. */
    String scrub(String text) {
        if (text == null || text.isEmpty() || issued.contains(text)) {
            return text;
        }
        for (Span found = CLOUD_ID.find(text, 0); found != null; found = CLOUD_ID.find(text, found.end())) {
            String id = text.substring(found.end() - UUID_LENGTH, found.end());
            literal(id, cloud(id));
        }
        for (Span found = MENTION.find(text, 0); found != null; found = MENTION.find(text, found.end())) {
            String name = mentioned(text.substring(found.start(), found.end()));
            if (!issued.contains(name)) {
                literal(name, placeholder("name", name, n -> "User " + n));
            }
        }
        String out = literals(text);
        out = replace(out, AUTHORIZATION, match -> credential(match) ? token(match) : match);
        out = replace(out, JWT, this::token);
        out = replace(out, API_TOKEN, this::token);
        out = replace(out, SITE, match -> site(match, false));
        out = replace(out, ENCODED_ACCOUNT_ID, match -> literal(match,
                account(match.substring(0, match.indexOf('%')) + ":"
                        + match.substring(match.indexOf('%') + 3))));
        out = replace(out, ACCOUNT_ID, match -> literal(match, account(match)));
        out = replace(out, EMAIL, match -> placeholderAddress(match) ? match
                : literal(match, placeholder("email", match, n -> "user-" + n + "@" + PLACEHOLDER_DOMAIN)));
        out = replace(out, OPAQUE, match -> opaque(match)
                ? literal(match, placeholder("opaque", match, n -> "opaque-" + n)) : match);
        return out;
    }

    /**
     * The rules a recording still breaks: the names of the checks that
     * found a site host, an address, a credential or an account id in
     * {@code text}. Empty for a clean recording.
     */
    static List<String> leaks(String text) {
        List<String> found = new ArrayList<>();
        String lower = text.toLowerCase(Locale.ROOT);
        if (lower.contains("atlassian.net")) {
            found.add("site hostname");
        }
        if (lower.contains("atlassian-dev.net")) {
            found.add("Forge trigger hostname");
        }
        if (matches(text, EMAIL, match -> !placeholderAddress(match))) {
            found.add("email address");
        }
        if (matches(text, AUTHORIZATION, RecordingScrubber::credential)) {
            found.add("authorization credential");
        }
        if (matches(text, JWT, match -> true) || matches(text, API_TOKEN, match -> true)
                || matches(text, OPAQUE, RecordingScrubber::opaque)) {
            found.add("token");
        }
        if (matches(text, ACCOUNT_ID, match -> true)
                || matches(text, ENCODED_ACCOUNT_ID, match -> true)) {
            found.add("account id");
        }
        if (matches(text, MENTION, match -> !mentioned(match).startsWith("User "))) {
            found.add("name of a mentioned user");
        }
        return found;
    }

    private static boolean matches(String text, Finder finder, Predicate<String> counts) {
        for (Span found = finder.find(text, 0); found != null; found = finder.find(text, found.end())) {
            if (counts.test(text.substring(found.start(), found.end()))) {
                return true;
            }
        }
        return false;
    }

    private static boolean placeholderAddress(String address) {
        return address.toLowerCase(Locale.ROOT).endsWith("@" + PLACEHOLDER_DOMAIN);
    }

    /** Whether an Authorization-like match carries a credential and not prose. */
    private static boolean credential(String match) {
        String value = match.substring(match.indexOf(' ') + 1).trim();
        return value.chars().anyMatch(Character::isDigit)
                && value.chars().anyMatch(Character::isUpperCase);
    }

    /** Whether a long run of token characters mixes upper case, lower case and digits. */
    private static boolean opaque(String match) {
        return match.chars().anyMatch(Character::isDigit)
                && match.chars().anyMatch(Character::isUpperCase)
                && match.chars().anyMatch(Character::isLowerCase);
    }

    private String site(String host, boolean literal) {
        String name = placeholder("site", host.toLowerCase(Locale.ROOT),
                n -> "site-" + n + "." + PLACEHOLDER_DOMAIN);
        return literal ? name : literal(host, name);
    }

    private String account(String id) {
        return placeholder("account", id, n -> "account-" + n);
    }

    private String cloud(String id) {
        return placeholder("cloud", id.toLowerCase(Locale.ROOT),
                n -> String.format(Locale.ROOT, "00000000-0000-0000-0000-%012d", n));
    }

    private String token(String token) {
        return literal(token, placeholder("token", token, n -> "token-" + n));
    }

    private String placeholder(String kind, String real, IntFunction<String> format) {
        Map<String, String> table = tables.computeIfAbsent(kind, k -> new LinkedHashMap<>());
        String placeholder = table.computeIfAbsent(real, k -> format.apply(table.size() + 1));
        issued.add(placeholder);
        return placeholder;
    }

    /** Has {@code real} replaced by {@code placeholder} wherever it appears from now on. */
    private String literal(String real, String placeholder) {
        if (real != null && real.length() >= 4 && !real.equals(placeholder)) {
            String first = literals.putIfAbsent(real, placeholder);
            if (first != null) {
                return first;
            }
        }
        return placeholder;
    }

    private String literals(String text) {
        List<Map.Entry<String, String>> longestFirst = new ArrayList<>(literals.entrySet());
        longestFirst.sort(Comparator.comparingInt(
                (Map.Entry<String, String> entry) -> entry.getKey().length()).reversed());
        String out = text;
        for (Map.Entry<String, String> entry : longestFirst) {
            out = out.replace(entry.getKey(), entry.getValue());
        }
        return out;
    }

    private static String replace(String text, Finder finder, Function<String, String> replacement) {
        StringBuilder out = new StringBuilder();
        int copied = 0;
        for (Span found = finder.find(text, 0); found != null; found = finder.find(text, found.end())) {
            out.append(text, copied, found.start());
            out.append(replacement.apply(text.substring(found.start(), found.end())));
            copied = found.end();
        }
        return out.append(text, copied, text.length()).toString();
    }

    // ---- finders ------------------------------------------------------------------

    /** Where one match starts and the offset after its last char. */
    record Span(int start, int end) {
    }

    /** Finds the leftmost match that starts at or after an offset. */
    @FunctionalInterface
    interface Finder {

        /** The first match starting at or after {@code from}, or {@code null}. */
        Span find(String text, int from);
    }

    /** Matches at one start offset. */
    @FunctionalInterface
    private interface Anchored {

        /** The offset after the match that starts at {@code start}, or {@code -1}. */
        int end(String text, int start);
    }

    private static Finder eachStart(Anchored anchored) {
        return (text, from) -> {
            for (int start = from; start < text.length(); start++) {
                int end = anchored.end(text, start);
                if (end >= 0) {
                    return new Span(start, end);
                }
            }
            return null;
        };
    }

    private static int authorizationEnd(String text, int start) {
        int at;
        if (text.startsWith("Basic", start)) {
            at = start + "Basic".length();
        } else if (text.startsWith("Bearer", start)) {
            at = start + "Bearer".length();
        } else {
            return -1;
        }
        if (!boundaryBefore(text, start)) {
            return -1;
        }
        int blank = TextScan.runLength(text, at, StringUtil::isAsciiWhitespace);
        int value = TextScan.runLength(text, at + blank, RecordingScrubber::credentialChar);
        return blank > 0 && value >= 16 ? at + blank + value : -1;
    }

    private static int jwtEnd(String text, int start) {
        if (!text.startsWith("eyJ", start)) {
            return -1;
        }
        int at = start + 3;
        for (int part = 0; part < 2; part++) {
            int run = TextScan.runLength(text, at, RecordingScrubber::jwtChar);
            at += run;
            if (run < 8 || at >= text.length() || text.charAt(at) != '.') {
                return -1;
            }
            at++;
        }
        return at + TextScan.runLength(text, at, RecordingScrubber::jwtChar);
    }

    private static int apiTokenEnd(String text, int start) {
        if (!text.startsWith("AT", start) || !text.startsWith("TT", start + 3)
                || !isAsciiUpper(text.charAt(start + 2)) || !boundaryBefore(text, start)) {
            return -1;
        }
        int run = TextScan.runLength(text, start + 5, c -> jwtChar(c) || c == '=');
        return run >= 8 ? start + 5 + run : -1;
    }

    private static int cloudIdEnd(String text, int start) {
        int at;
        if (text.startsWith("/ex/confluence/", start)) {
            at = start + "/ex/confluence/".length();
        } else if (text.startsWith("cloudId=", start)) {
            at = start + "cloudId=".length();
        } else if (text.startsWith("/tenantinfo/", start)) {
            at = start + "/tenantinfo/".length();
        } else if (text.startsWith("ari:cloud:", start)) {
            at = start + "ari:cloud:".length();
            at += TextScan.runLength(text, at, c -> StringUtil.isAsciiLowerCase(c) || c == '.' || c == '-');
            if (at >= text.length() || text.charAt(at) != ':') {
                return -1;
            }
            at++;
        } else {
            return -1;
        }
        return uuidAt(text, at) ? at + UUID_LENGTH : -1;
    }

    /** The name a match of {@link #MENTION} ends with. */
    private static String mentioned(String match) {
        return match.substring(match.indexOf('@') + 1);
    }

    private static int mentionEnd(String text, int start) {
        if (!text.startsWith("text", start)) {
            return -1;
        }
        int at = start + "text".length();
        for (String part : new String[] {"\"", ":", "\"", "@"}) {
            if (part.equals("\"") && text.startsWith("\\", at)) {
                at++; // JSON inside a JSON string.
            }
            if (!text.startsWith(part, at)) {
                return -1;
            }
            at++;
        }
        int name = TextScan.runLength(text, at, c -> c != '"' && c != '\\');
        return name > 0 ? at + name : -1;
    }

    private static int accountIdEnd(String text, int start) {
        int digits = digitRun(text, start);
        if (digits >= 4 && digits <= 8 && boundaryBefore(text, start)) {
            int colon = start + digits;
            int uuid = colon + 1;
            if (colon < text.length() && text.charAt(colon) == ':' && uuidAt(text, uuid)
                    && boundaryAfter(text, uuid + UUID_LENGTH)) {
                return uuid + UUID_LENGTH;
            }
        }
        int end = start + 24;
        if (end > text.length() || (start > 0 && hexOrDash(text.charAt(start - 1)))
                || (end < text.length() && hexOrDash(text.charAt(end)))) {
            return -1;
        }
        for (int i = start; i < end; i++) {
            char c = text.charAt(i);
            if (!StringUtil.isAsciiDigit(c) && (c < 'a' || c > 'f')) {
                return -1;
            }
        }
        return end;
    }

    private static int encodedAccountIdEnd(String text, int start) {
        int digits = digitRun(text, start);
        if (digits < 4 || digits > 8) {
            return -1;
        }
        boolean afterEscape = start >= 3 && text.charAt(start - 3) == '%'
                && Strings.isHex(text.charAt(start - 2)) && Strings.isHex(text.charAt(start - 1));
        if (!afterEscape && start > 0) {
            char before = text.charAt(start - 1);
            if (before == '%' || StringUtil.isAsciiLetter(before) || StringUtil.isAsciiDigit(before)) {
                return -1;
            }
        }
        int colon = start + digits;
        if (!text.startsWith("%3A", colon) && !text.startsWith("%3a", colon)) {
            return -1;
        }
        int uuid = colon + 3;
        return uuidAt(text, uuid) && boundaryAfter(text, uuid + UUID_LENGTH) ? uuid + UUID_LENGTH : -1;
    }

    /**
     * The longest {@code label(.label)*} from the first label char at or
     * after {@code from} that {@code .atlassian.net} follows, with that suffix.
     */
    private static Span findSite(String text, int from) {
        int length = text.length();
        int start = from;
        while (start < length) {
            if (!labelChar(text.charAt(start))) {
                start++;
                continue;
            }
            int at = start;
            int end = -1;
            while (true) {
                at += TextScan.runLength(text, at, RecordingScrubber::labelChar);
                if (TextScan.indexOfIgnoreCase(text.subSequence(at, Math.min(length, at + SITE_SUFFIX.length())),
                        SITE_SUFFIX, 0) == 0) {
                    end = at + SITE_SUFFIX.length();
                }
                if (at + 1 < length && text.charAt(at) == '.' && labelChar(text.charAt(at + 1))) {
                    at++;
                } else {
                    break;
                }
            }
            if (end >= 0) {
                return new Span(start, end);
            }
            // No later start inside these labels can match: each sees a subset of the same ends.
            start = at;
        }
        return null;
    }

    private static Span findEmail(String text, int from) {
        int length = text.length();
        int start = from;
        while (start < length) {
            if (!mailboxChar(text.charAt(start))) {
                start++;
                continue;
            }
            int at = start + TextScan.runLength(text, start, RecordingScrubber::mailboxChar);
            int mailboxEnd = at;
            if (at < length && text.charAt(at) == '@') {
                at++;
                int label = TextScan.runLength(text, at, RecordingScrubber::labelChar);
                at += label;
                int end = -1;
                while (label > 0 && at + 1 < length && text.charAt(at) == '.' && labelChar(text.charAt(at + 1))) {
                    at++;
                    at += TextScan.runLength(text, at, RecordingScrubber::labelChar);
                    end = at;
                }
                if (end >= 0) {
                    return new Span(start, end);
                }
            }
            // Every later start in this mailbox run reaches the same '@' and fails the same way.
            start = mailboxEnd;
        }
        return null;
    }

    private static Span findOpaque(String text, int from) {
        int length = text.length();
        int start = from;
        while (start < length) {
            int run = TextScan.runLength(text, start, c -> TextScan.isWordChar((char) c));
            if (run >= 32) {
                int end = start + run;
                for (int pad = 0; pad < 2 && end < length && text.charAt(end) == '='; pad++) {
                    end++;
                }
                return new Span(start, end);
            }
            start += Math.max(run, 1);
        }
        return null;
    }

    /** Whether a UUID in 8-4-4-4-12 hex form starts at {@code at}. */
    private static boolean uuidAt(String text, int at) {
        return at >= 0 && at + UUID_LENGTH <= text.length()
                && Strings.isUuid(text.substring(at, at + UUID_LENGTH));
    }

    /** The count of ASCII digits from {@code start}, counted no further than nine. */
    private static int digitRun(String text, int start) {
        int end = Math.min(text.length(), start + 9);
        int at = start;
        while (at < end && StringUtil.isAsciiDigit(text.charAt(at))) {
            at++;
        }
        return at - start;
    }

    /** Whether no word character stands directly before {@code at}. */
    private static boolean boundaryBefore(String text, int at) {
        return at == 0 || !TextScan.isWordChar(text.charAt(at - 1));
    }

    /** Whether no word character stands at {@code at}. */
    private static boolean boundaryAfter(String text, int at) {
        return at >= text.length() || !TextScan.isWordChar(text.charAt(at));
    }

    private static boolean isAsciiUpper(char c) {
        return c >= 'A' && c <= 'Z';
    }

    private static boolean alphanumeric(int c) {
        return StringUtil.isAsciiLetter(c) || StringUtil.isAsciiDigit(c);
    }

    private static boolean hexOrDash(char c) {
        return c == '-' || Strings.isHex(c);
    }

    private static boolean labelChar(int c) {
        return alphanumeric(c) || c == '-';
    }

    private static boolean jwtChar(int c) {
        return alphanumeric(c) || c == '_' || c == '-';
    }

    private static boolean credentialChar(int c) {
        return jwtChar(c) || c == '+' || c == '/' || c == '=' || c == '.';
    }

    private static boolean mailboxChar(int c) {
        return alphanumeric(c) || c == '.' || c == '_' || c == '%' || c == '+' || c == '-';
    }
}
