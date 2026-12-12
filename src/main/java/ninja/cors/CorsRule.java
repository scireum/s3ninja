/*
 * Made with all the love in the world
 * by scireum in Stuttgart, Germany
 *
 * Copyright by scireum GmbH
 * https://www.scireum.de - info@scireum.de
 */

package ninja.cors;

import javax.annotation.Nullable;
import java.util.List;

/**
 * Represents a single rule of a bucket's CORS configuration.
 * <p>
 * An origin or header may contain a single <tt>*</tt> as wildcard, as permitted by S3.
 *
 * @param allowedOrigins the origins this rule applies to
 * @param allowedMethods the HTTP methods this rule applies to
 * @param allowedHeaders headers which a request may send
 * @param exposeHeaders  headers which a browser may expose to the requesting script
 * @param maxAgeSeconds  how long a browser may cache the result of a preflight request, or <tt>-1</tt> if unset
 * @param id             the optional identifier of the rule
 */
public record CorsRule(List<String> allowedOrigins,
                       List<String> allowedMethods,
                       List<String> allowedHeaders,
                       List<String> exposeHeaders,
                       int maxAgeSeconds,
                       @Nullable String id) {

    /**
     * Creates a new rule and makes its lists immutable.
     */
    public CorsRule {
        allowedOrigins = List.copyOf(allowedOrigins);
        allowedMethods = List.copyOf(allowedMethods);
        allowedHeaders = List.copyOf(allowedHeaders);
        exposeHeaders = List.copyOf(exposeHeaders);
    }

    /**
     * Determines if the given origin is matched by this rule.
     *
     * @param origin the origin of the request
     * @return <tt>true</tt> if the origin is allowed, <tt>false</tt> otherwise
     */
    public boolean matchesOrigin(String origin) {
        return allowedOrigins.stream().anyMatch(pattern -> matches(pattern, origin, false));
    }

    /**
     * Determines if the given method is allowed by this rule.
     *
     * @param method the HTTP method of the request
     * @return <tt>true</tt> if the method is allowed, <tt>false</tt> otherwise
     */
    public boolean matchesMethod(String method) {
        return allowedMethods.stream().anyMatch(allowed -> allowed.equalsIgnoreCase(method));
    }

    /**
     * Determines if all given headers are allowed by this rule.
     *
     * @param headers the headers requested by a preflight request
     * @return <tt>true</tt> if every header is allowed, <tt>false</tt> otherwise
     */
    public boolean matchesHeaders(List<String> headers) {
        return headers.stream().allMatch(this::matchesHeader);
    }

    /**
     * Determines if the given header is allowed by this rule, ignoring its case.
     */
    private boolean matchesHeader(String header) {
        return allowedHeaders.stream().anyMatch(pattern -> matches(pattern, header, true));
    }

    /**
     * Matches a value against a pattern which may contain a single <tt>*</tt>.
     * <p>
     * The wildcard stands for any number of characters, including none. Without one, the value has to equal the
     * pattern.
     *
     * @param pattern    the pattern of the rule
     * @param value      the value of the request
     * @param ignoreCase whether upper and lower case are treated alike, as it is the case for header names
     * @return <tt>true</tt> if the value matches the pattern, <tt>false</tt> otherwise
     */
    private static boolean matches(String pattern, String value, boolean ignoreCase) {
        int wildcard = pattern.indexOf('*');
        if (wildcard < 0) {
            return ignoreCase ? pattern.equalsIgnoreCase(value) : pattern.equals(value);
        }

        String prefix = pattern.substring(0, wildcard);
        String suffix = pattern.substring(wildcard + 1);
        if (value.length() < prefix.length() + suffix.length()) {
            return false;
        }

        boolean prefixMatches = ignoreCase
                                ? value.regionMatches(true, 0, prefix, 0, prefix.length())
                                : value.startsWith(prefix);
        int suffixStart = value.length() - suffix.length();
        boolean suffixMatches = ignoreCase
                                ? value.regionMatches(true, suffixStart, suffix, 0, suffix.length())
                                : value.endsWith(suffix);

        return prefixMatches && suffixMatches;
    }
}
