/*
 * Made with all the love in the world
 * by scireum in Stuttgart, Germany
 *
 * Copyright by scireum GmbH
 * https://www.scireum.de - info@scireum.de
 */

package ninja.cors;

import ninja.errors.S3ErrorCode;
import sirius.kernel.commons.Strings;
import sirius.kernel.xml.StructuredNode;
import sirius.kernel.xml.XMLReader;

import javax.annotation.Nullable;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Represents the CORS configuration of a bucket.
 * <p>
 * A configuration is a list of {@link CorsRule rules}, of which the first matching one decides whether a cross-origin
 * request is allowed.
 */
public final class CorsConfiguration {

    private static final int MAX_RULES = 100;
    private static final int MAX_ID_LENGTH = 255;
    private static final Set<String> ALLOWED_METHODS = Set.of("GET", "PUT", "POST", "DELETE", "HEAD");
    private static final String ROOT_ELEMENT = "CORSConfiguration";
    private static final String RULE_ELEMENT = "CORSRule";

    private final List<CorsRule> rules;

    private CorsConfiguration(List<CorsRule> rules) {
        this.rules = List.copyOf(rules);
    }

    /**
     * Returns all rules of this configuration.
     *
     * @return the rules of this configuration
     */
    public List<CorsRule> rules() {
        return rules;
    }

    /**
     * Finds the first rule which matches the given request.
     *
     * @param origin  the origin of the request
     * @param method  the HTTP method of the request
     * @param headers the headers requested by a preflight request, empty for an actual request
     * @return the first matching rule, or an empty optional if the request is not allowed
     */
    public Optional<CorsRule> findRule(String origin, String method, List<String> headers) {
        return rules.stream()
                    .filter(rule -> rule.matchesOrigin(origin))
                    .filter(rule -> rule.matchesMethod(method))
                    .filter(rule -> rule.matchesHeaders(headers))
                    .findFirst();
    }

    /**
     * Parses a CORS configuration as sent by <tt>PutBucketCors</tt>.
     *
     * @param content the XML document to parse
     * @return the parsed configuration, or the error to answer the request with
     */
    public static ParseResult parse(byte[] content) {
        AtomicReference<ParseResult> result =
                new AtomicReference<>(ParseResult.failure(S3ErrorCode.MalformedXML,
                                                          "The CORS configuration could not be parsed."));

        XMLReader reader = new XMLReader();
        reader.addHandler(ROOT_ELEMENT, root -> result.set(parseConfiguration(root)));
        try {
            reader.parse(new ByteArrayInputStream(content));
        } catch (IOException exception) {
            return ParseResult.failure(S3ErrorCode.MalformedXML,
                                       "The CORS configuration is not well-formed XML.");
        }

        return result.get();
    }

    /**
     * Turns the root element of a CORS configuration into its rules.
     * <p>
     * A configuration needs at least one rule and may hold up to {@value #MAX_RULES} of them. The first rule which is
     * not valid makes the whole configuration fail.
     *
     * @param root the <tt>CORSConfiguration</tt> element
     * @return the parsed configuration, or the error to answer the request with
     */
    private static ParseResult parseConfiguration(StructuredNode root) {
        List<StructuredNode> ruleNodes = root.queryNodeList(RULE_ELEMENT);
        if (ruleNodes.isEmpty()) {
            return ParseResult.failure(S3ErrorCode.MalformedXML,
                                       "The CORS configuration must contain at least one rule.");
        }
        if (ruleNodes.size() > MAX_RULES) {
            return ParseResult.failure(S3ErrorCode.InvalidRequest,
                                       "The CORS configuration must not contain more than " + MAX_RULES + " rules.");
        }

        List<CorsRule> rules = new ArrayList<>(ruleNodes.size());
        Set<String> ids = new HashSet<>();
        try {
            for (StructuredNode ruleNode : ruleNodes) {
                rules.add(parseRule(ruleNode, ids));
            }
        } catch (InvalidRuleException exception) {
            return ParseResult.failure(exception.getErrorCode(), exception.getMessage());
        }

        return ParseResult.success(new CorsConfiguration(rules));
    }

    /**
     * Turns a <tt>CORSRule</tt> element into a rule.
     * <p>
     * A rule needs at least one origin and one method. Methods are normalised to upper case and have to be among the
     * ones S3 supports, origins and headers may contain a single wildcard at most, and the optional ID has to be
     * unique within the configuration.
     *
     * @param ruleNode the <tt>CORSRule</tt> element
     * @param ids      the IDs of the rules parsed so far, to which the ID of this rule is added
     * @return the parsed rule
     * @throws InvalidRuleException if the rule is not valid
     */
    private static CorsRule parseRule(StructuredNode ruleNode, Set<String> ids) {
        List<String> origins = valuesOf(ruleNode, "AllowedOrigin");
        List<String> methods = valuesOf(ruleNode, "AllowedMethod");
        if (origins.isEmpty() || methods.isEmpty()) {
            throw new InvalidRuleException(S3ErrorCode.MalformedXML,
                                           "Each CORS rule must contain at least one AllowedOrigin and one AllowedMethod.");
        }

        for (String origin : origins) {
            verifySingleWildcard(origin, "AllowedOrigin");
        }

        List<String> normalizedMethods = new ArrayList<>(methods.size());
        for (String method : methods) {
            String normalized = method.toUpperCase();
            if (!ALLOWED_METHODS.contains(normalized)) {
                throw new InvalidRuleException(S3ErrorCode.InvalidRequest,
                                               "Found unsupported HTTP method in CORS config. Unsupported method is "
                                               + method);
            }
            normalizedMethods.add(normalized);
        }

        List<String> headers = valuesOf(ruleNode, "AllowedHeader");
        for (String header : headers) {
            verifySingleWildcard(header, "AllowedHeader");
        }

        String id = ruleNode.queryString("ID");
        if (Strings.isFilled(id)) {
            if (id.length() > MAX_ID_LENGTH) {
                throw new InvalidRuleException(S3ErrorCode.InvalidRequest,
                                               "The ID of a CORS rule must not be longer than " + MAX_ID_LENGTH
                                               + " characters.");
            }
            if (!ids.add(id)) {
                throw new InvalidRuleException(S3ErrorCode.InvalidRequest,
                                               "The ID of every CORS rule must be unique.");
            }
        } else {
            id = null;
        }

        return new CorsRule(origins,
                            normalizedMethods,
                            headers,
                            valuesOf(ruleNode, "ExposeHeader"),
                            parseMaxAgeSeconds(ruleNode),
                            id);
    }

    /**
     * Collects the trimmed texts of all child elements with the given name.
     * <p>
     * Empty elements are kept as empty strings, as S3 accepts and stores an empty <tt>AllowedOrigin</tt>. An empty
     * origin or header matches no request, while an empty method is refused as unsupported later on.
     *
     * @param parent the element to search in
     * @param name   the name of the child elements
     * @return the texts of the child elements, in the order of the document
     */
    private static List<String> valuesOf(StructuredNode parent, String name) {
        return parent.queryNodeList(name).stream().map(node -> node.getNode().getTextContent().trim()).toList();
    }

    /**
     * Ensures that the given origin or header contains one <tt>*</tt> at most, as S3 permits no more.
     *
     * @param value   the value to check
     * @param element the name of the element the value was taken from, which is named in the error
     * @throws InvalidRuleException if the value contains more than one wildcard
     */
    private static void verifySingleWildcard(String value, String element) {
        int firstWildcard = value.indexOf('*');
        if (firstWildcard >= 0 && value.indexOf('*', firstWildcard + 1) >= 0) {
            throw new InvalidRuleException(S3ErrorCode.InvalidRequest,
                                           "The " + element + " element must not contain more than one wildcard.");
        }
    }

    /**
     * Reads the optional <tt>MaxAgeSeconds</tt> of a rule.
     *
     * @param ruleNode the <tt>CORSRule</tt> element
     * @return the number of seconds, or <tt>-1</tt> if the rule states none
     * @throws InvalidRuleException if the value is no integer or negative
     */
    private static int parseMaxAgeSeconds(StructuredNode ruleNode) {
        String value = ruleNode.queryString("MaxAgeSeconds");
        if (Strings.isEmpty(value)) {
            return -1;
        }

        try {
            int maxAgeSeconds = Integer.parseInt(value.trim());
            if (maxAgeSeconds < 0) {
                throw new InvalidRuleException(S3ErrorCode.InvalidRequest,
                                               "The MaxAgeSeconds element must be a non-negative integer.");
            }
            return maxAgeSeconds;
        } catch (NumberFormatException exception) {
            throw new InvalidRuleException(S3ErrorCode.InvalidRequest,
                                           "The MaxAgeSeconds element must be a non-negative integer.");
        }
    }

    /**
     * The result of parsing a CORS configuration.
     *
     * @param configuration the parsed configuration, or <tt>null</tt> if parsing failed
     * @param errorCode     the error to answer the request with, or <tt>null</tt> if parsing succeeded
     * @param message       the message of the error, or <tt>null</tt> if parsing succeeded
     */
    public record ParseResult(@Nullable CorsConfiguration configuration,
                              @Nullable S3ErrorCode errorCode,
                              @Nullable String message) {

        /**
         * Determines if parsing succeeded.
         *
         * @return <tt>true</tt> if a configuration was parsed, <tt>false</tt> otherwise
         */
        public boolean isSuccessful() {
            return configuration != null;
        }

        /**
         * Creates the result of a successful parse.
         *
         * @param configuration the parsed configuration
         * @return a result which carries the configuration and no error
         */
        static ParseResult success(CorsConfiguration configuration) {
            return new ParseResult(configuration, null, null);
        }

        /**
         * Creates the result of a failed parse.
         *
         * @param errorCode the error to answer the request with
         * @param message   the message of the error
         * @return a result which carries the error and no configuration
         */
        static ParseResult failure(S3ErrorCode errorCode, String message) {
            return new ParseResult(null, errorCode, message);
        }
    }

    /**
     * Signals that a rule is not valid, and carries the error to answer the request with.
     * <p>
     * It is only used to leave the parsing of a configuration early and never leaves this class.
     */
    private static class InvalidRuleException extends RuntimeException {

        private final S3ErrorCode errorCode;

        InvalidRuleException(S3ErrorCode errorCode, String message) {
            super(message);
            this.errorCode = errorCode;
        }

        S3ErrorCode getErrorCode() {
            return errorCode;
        }
    }
}
