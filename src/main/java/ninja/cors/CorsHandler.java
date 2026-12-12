/*
 * Made with all the love in the world
 * by scireum in Stuttgart, Germany
 *
 * Copyright by scireum GmbH
 * https://www.scireum.de - info@scireum.de
 */

package ninja.cors;

import com.google.common.io.ByteStreams;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import ninja.Bucket;
import ninja.Storage;
import ninja.errors.S3ErrorCode;
import ninja.errors.S3ErrorSynthesizer;
import sirius.kernel.commons.Strings;
import sirius.kernel.di.std.Part;
import sirius.kernel.di.std.Register;
import sirius.kernel.health.Exceptions;
import sirius.kernel.health.Log;
import sirius.web.cors.AllowedOrigin;
import sirius.web.cors.CorsAllowOriginResolver;
import sirius.web.http.Response;
import sirius.web.http.WebContext;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Stores the CORS configuration of buckets and applies it to requests.
 */
@Register(classes = CorsHandler.class)
public class CorsHandler {

    private static final Log LOG = Log.get("cors");
    private static final int MAX_CONFIGURATION_SIZE = 64 * 1024;

    private static final String HEADER_ORIGIN = "Origin";
    private static final String HEADER_REQUEST_METHOD = "Access-Control-Request-Method";
    private static final String HEADER_REQUEST_HEADERS = "Access-Control-Request-Headers";
    private static final String VARY_VALUE =
            "Origin, Access-Control-Request-Headers, Access-Control-Request-Method";
    private static final String CORS_NOT_ALLOWED_MESSAGE = "CORSResponse: This CORS request is not allowed. "
                                                           + "This is usually because the evaluation of Origin, "
                                                           + "request method / Access-Control-Request-Method or "
                                                           + "Access-Control-Request-Headers are not whitelisted "
                                                           + "by the resource's CORS spec.";
    private static final String CORS_NOT_ENABLED_MESSAGE = "CORSResponse: CORS is not enabled for this bucket.";
    private static final String CORS_BUCKET_NOT_FOUND_MESSAGE = "CORSResponse: Bucket not found";
    private static final String ORIGIN_NEEDED_MESSAGE = "Insufficient information. Origin request header needed.";

    /**
     * The entity tag is always exposed, as it is of interest to S3 clients even without an explicit CORS rule.
     */
    private static final String EXPOSED_ETAG = "ETag";

    @Part
    private Storage storage;

    @Part
    private S3ErrorSynthesizer errorSynthesizer;

    @Part
    private CorsAllowOriginResolver corsOriginResolver;

    /**
     * Answers a <tt>GET /bucket?cors</tt> request.
     *
     * @param webContext the request to process
     * @param bucket     the requested bucket
     * @param key        the requested object's key, potentially <b>null</b>
     */
    public void getConfiguration(WebContext webContext, Bucket bucket, @Nullable String key) {
        File configurationFile = bucket.getCorsFile();
        if (!configurationFile.isFile()) {
            errorSynthesizer.synthesiseError(webContext,
                                             bucket.getName(),
                                             key,
                                             S3ErrorCode.NoSuchCORSConfiguration,
                                             "The CORS configuration does not exist");
            return;
        }

        // The configuration may change at any time, so a client must not answer the next request from its cache.
        Response response = webContext.respondWith().notCached();
        response.setHeader(HttpHeaderNames.CONTENT_TYPE, "application/xml");
        response.file(configurationFile);
    }

    /**
     * Returns the CORS rules stored for the given bucket.
     *
     * @param bucket the bucket to inspect
     * @return the stored rules, or an empty list if the bucket has no CORS configuration
     */
    public List<CorsRule> getRules(Bucket bucket) {
        return load(bucket).map(CorsConfiguration::rules).orElseGet(List::of);
    }

    /**
     * Answers a <tt>PUT /bucket?cors</tt> request.
     *
     * @param webContext the request to process
     * @param bucket     the requested bucket
     * @param key        the requested object's key, potentially <b>null</b>
     */
    public void putConfiguration(WebContext webContext, Bucket bucket, @Nullable String key) {
        byte[] content;
        try (InputStream input = webContext.getContent()) {
            content = ByteStreams.toByteArray(ByteStreams.limit(input, MAX_CONFIGURATION_SIZE + 1L));
        } catch (IOException exception) {
            answerMalformed(webContext, bucket, key, "The CORS configuration could not be read.");
            return;
        }

        if (content.length > MAX_CONFIGURATION_SIZE) {
            answerMalformed(webContext, bucket, key, "The CORS configuration is too large.");
            return;
        }

        CorsConfiguration.ParseResult result = CorsConfiguration.parse(content);
        if (!result.isSuccessful()) {
            errorSynthesizer.synthesiseError(webContext, bucket.getName(), key, result.errorCode(), result.message());
            return;
        }

        try {
            writeConfiguration(bucket, content);
        } catch (IOException exception) {
            Exceptions.handle(LOG, exception);
            errorSynthesizer.synthesiseError(webContext,
                                             bucket.getName(),
                                             key,
                                             S3ErrorCode.InternalError,
                                             "The CORS configuration could not be stored.");
            return;
        }

        webContext.respondWith().status(HttpResponseStatus.OK);
    }

    /**
     * Answers a <tt>DELETE /bucket?cors</tt> request.
     *
     * @param webContext the request to process
     * @param bucket     the requested bucket
     * @param key        the requested object's key, potentially <b>null</b>
     */
    public void deleteConfiguration(WebContext webContext, Bucket bucket, @Nullable String key) {
        try {
            Files.deleteIfExists(bucket.getCorsFile().toPath());
        } catch (IOException exception) {
            Exceptions.handle(LOG, exception);
            errorSynthesizer.synthesiseError(webContext,
                                             bucket.getName(),
                                             key,
                                             S3ErrorCode.InternalError,
                                             "The CORS configuration could not be deleted.");
            return;
        }

        webContext.respondWith().status(HttpResponseStatus.NO_CONTENT);
    }

    /**
     * Answers a CORS preflight request, i.e. an <tt>OPTIONS</tt> request sent by a browser.
     * <p>
     * The refusals follow what S3 answers: <tt>BadRequest</tt> without an <tt>Origin</tt>, and
     * <tt>AccessForbidden</tt> if the bucket does not exist, has no CORS configuration, or none of its rules allows
     * the request. A request which names no <tt>Access-Control-Request-Method</tt> is refused like one which no rule
     * allows. This is an assumption, as S3's answer is only known for a bucket without a configuration.
     *
     * @param webContext the request to process
     * @param bucketName the requested bucket
     * @param key        the requested object's key, potentially <b>null</b>
     */
    public void handlePreflight(WebContext webContext, String bucketName, @Nullable String key) {
        String origin = webContext.getHeader(HEADER_ORIGIN);
        if (Strings.isEmpty(origin)) {
            errorSynthesizer.synthesiseError(webContext,
                                             bucketName,
                                             key,
                                             S3ErrorCode.BadRequest,
                                             ORIGIN_NEEDED_MESSAGE);
            return;
        }

        Bucket bucket = storage.getBucket(bucketName);
        if (!bucket.exists()) {
            answerForbidden(webContext, bucketName, key, CORS_BUCKET_NOT_FOUND_MESSAGE);
            return;
        }

        Optional<CorsConfiguration> configuration = load(bucket);
        if (configuration.isEmpty()) {
            answerForbidden(webContext, bucketName, key, CORS_NOT_ENABLED_MESSAGE);
            return;
        }

        String requestedMethod = webContext.getHeader(HEADER_REQUEST_METHOD);
        List<String> requestedHeaders = requestedHeaders(webContext);
        Optional<CorsRule> matchingRule = Strings.isEmpty(requestedMethod)
                                          ? Optional.empty()
                                          : configuration.get()
                                                         .findRule(origin, requestedMethod.trim(), requestedHeaders);
        if (matchingRule.isEmpty()) {
            answerForbidden(webContext, bucketName, key, CORS_NOT_ALLOWED_MESSAGE);
            return;
        }

        CorsRule rule = matchingRule.get();
        Response response = webContext.respondWith();
        applyCommonHeaders(response, rule, origin);
        if (!requestedHeaders.isEmpty()) {
            response.setHeader(HttpHeaderNames.ACCESS_CONTROL_ALLOW_HEADERS, String.join(", ", requestedHeaders));
        }
        if (rule.maxAgeSeconds() >= 0) {
            response.setHeader(HttpHeaderNames.ACCESS_CONTROL_MAX_AGE, rule.maxAgeSeconds());
        }
        response.status(HttpResponseStatus.OK);
    }

    /**
     * Resolves and stores the CORS origin for an actual request, i.e. one which is not a preflight request.
     * <p>
     * The resolved strategy is stored in the request scoped {@link sirius.web.cors.CorsContext CorsContext}, from
     * which Sirius applies the {@code Access-Control-Allow-Origin}, {@code Access-Control-Allow-Credentials} and
     * {@code Vary} headers to every response created for the request - including errors. This makes the headers part
     * of the response no matter which handler answers the request.
     *
     * @param webContext the request to process
     * @param bucketName the requested bucket, potentially <b>null</b>
     */
    public void resolveOrigin(WebContext webContext, @Nullable String bucketName) {
        String origin = webContext.getHeader(HEADER_ORIGIN);
        if (Strings.isEmpty(origin)) {
            return;
        }

        corsOriginResolver.tryResolveAndStoreOrigin(webContext,
                                                    () -> determineAllowedOrigin(webContext, bucketName, origin));
    }

    /**
     * Adds the headers the matching CORS rule wants to expose to the given response.
     * <p>
     * The entity tag is always exposed, as it is of interest to S3 clients even without an explicit CORS rule. The
     * rule's {@code ExposeHeader} entries are added on top of it if an {@code Origin} header matches a rule.
     *
     * @param webContext the request to process
     * @param bucketName the requested bucket, potentially <b>null</b>
     * @param response   the response to add the headers to
     */
    public void applyExposeHeaders(WebContext webContext, @Nullable String bucketName, Response response) {
        Set<String> exposedHeaders = new LinkedHashSet<>();
        exposedHeaders.add(EXPOSED_ETAG);

        String origin = webContext.getHeader(HEADER_ORIGIN);
        if (Strings.isFilled(origin) && Strings.isFilled(bucketName) && Bucket.isValidName(bucketName)) {
            Bucket bucket = storage.getBucket(bucketName);
            if (bucket.exists()) {
                load(bucket).flatMap(configuration -> configuration.findRule(origin,
                                                                             webContext.getRequest().method().name(),
                                                                             List.of()))
                           .ifPresent(rule -> rule.exposeHeaders()
                                                  .stream()
                                                  .filter(Strings::isFilled)
                                                  .forEach(exposedHeaders::add));
            }
        }

        response.setHeader(HttpHeaderNames.ACCESS_CONTROL_EXPOSE_HEADERS, String.join(", ", exposedHeaders));
    }

    /**
     * Determines what to answer the origin of an actual request with.
     * <p>
     * The origin is denied unless a rule of the bucket allows it for the method of the request. A denied origin makes
     * Sirius send no <tt>Access-Control-Allow-Origin</tt> at all, which is also what keeps it from reflecting any
     * origin on its own. Preflight requests are denied here as well, as {@link #handlePreflight} sets their headers
     * itself.
     *
     * @param webContext the request to process
     * @param bucketName the requested bucket, potentially <b>null</b>
     * @param origin     the origin the request names
     * @return the strategy to answer the origin with
     */
    private AllowedOrigin determineAllowedOrigin(WebContext webContext,
                                                 @Nullable String bucketName,
                                                 String origin) {
        HttpMethod method = webContext.getRequest().method();
        if (HttpMethod.OPTIONS.equals(method)
            || Strings.isEmpty(bucketName)
            || !Bucket.isValidName(bucketName)) {
            return new AllowedOrigin.Denied();
        }

        Bucket bucket = storage.getBucket(bucketName);
        if (!bucket.exists()) {
            return new AllowedOrigin.Denied();
        }

        Optional<CorsRule> matchingRule = load(bucket).flatMap(configuration -> configuration.findRule(origin,
                                                                                                     method.name(),
                                                                                                     List.of()));
        if (matchingRule.isEmpty()) {
            return new AllowedOrigin.Denied();
        }

        // A rule permitting every origin is answered with a wildcard. Note that this forbids credentials, as the
        // CORS standard does not allow combining a wildcard with `Access-Control-Allow-Credentials: true`.
        if (matchingRule.get().allowedOrigins().contains("*")) {
            return new AllowedOrigin.Wildcard();
        }

        return new AllowedOrigin.Specific(true, origin);
    }

    /**
     * Reads the headers a preflight request asks for.
     *
     * @param webContext the request to process
     * @return the trimmed entries of <tt>Access-Control-Request-Headers</tt>, or an empty list if there are none
     */
    private static List<String> requestedHeaders(WebContext webContext) {
        String headers = webContext.getHeader(HEADER_REQUEST_HEADERS);
        if (Strings.isEmpty(headers)) {
            return List.of();
        }

        return Arrays.stream(headers.split(",")).map(String::trim).filter(Strings::isFilled).toList();
    }

    /**
     * Adds the headers to the answer of a preflight request which only depend on the matching rule and the origin.
     * <p>
     * These are the allowed origin and methods, the permission to send credentials, the exposed headers and
     * <tt>Vary</tt>.
     *
     * @param response the response to add the headers to
     * @param rule     the rule which allows the request
     * @param origin   the origin the request names
     */
    private static void applyCommonHeaders(Response response, CorsRule rule, String origin) {
        String allowedOrigin = allowedOrigin(rule, origin);
        response.setHeader(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, allowedOrigin);
        response.setHeader(HttpHeaderNames.ACCESS_CONTROL_ALLOW_METHODS, String.join(", ", rule.allowedMethods()));
        // A wildcard must not be combined with credentials, as the CORS standard forbids it.
        if (!"*".equals(allowedOrigin)) {
            response.setHeader(HttpHeaderNames.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");
        }
        response.setHeader(HttpHeaderNames.VARY, VARY_VALUE);
        // An empty ExposeHeader element is stored as an empty value, which names no header to expose.
        List<String> exposedHeaders = rule.exposeHeaders().stream().filter(Strings::isFilled).toList();
        if (!exposedHeaders.isEmpty()) {
            response.setHeader(HttpHeaderNames.ACCESS_CONTROL_EXPOSE_HEADERS, String.join(", ", exposedHeaders));
        }
    }

    /**
     * Determines the value of <tt>Access-Control-Allow-Origin</tt>.
     *
     * @param rule   the rule which allows the request
     * @param origin the origin the request names
     * @return <tt>*</tt> if the rule allows every origin, the given origin otherwise
     */
    private static String allowedOrigin(CorsRule rule, String origin) {
        return rule.allowedOrigins().contains("*") ? "*" : origin;
    }

    /**
     * Loads the CORS configuration stored for the given bucket.
     * <p>
     * A stored configuration which cannot be read or parsed is logged and treated like a missing one, so that it
     * allows no cross-origin request.
     *
     * @param bucket the bucket to load the configuration of
     * @return the configuration, or an empty optional if the bucket has no usable one
     */
    private Optional<CorsConfiguration> load(Bucket bucket) {
        File configurationFile = bucket.getCorsFile();
        if (!configurationFile.isFile()) {
            return Optional.empty();
        }

        try {
            byte[] content = Files.readAllBytes(configurationFile.toPath());
            CorsConfiguration.ParseResult result = CorsConfiguration.parse(content);
            if (!result.isSuccessful()) {
                LOG.WARN("Stored CORS configuration for bucket '" + bucket.getName() + "' is invalid: "
                         + result.message() + " (error: " + result.errorCode() + ")");
                return Optional.empty();
            }
            return Optional.ofNullable(result.configuration());
        } catch (IOException exception) {
            Exceptions.handle(LOG, exception);
            return Optional.empty();
        }
    }

    /**
     * Stores the given CORS configuration for the bucket.
     * <p>
     * The content is written to a temporary file which then replaces the stored one. Where the file system permits
     * to do this atomically, a request which reads the configuration meanwhile sees either the old or the new one,
     * but never a part of it.
     *
     * @param bucket  the bucket to store the configuration for
     * @param content the XML document as it was received
     * @throws IOException if the configuration cannot be written
     */
    private void writeConfiguration(Bucket bucket, byte[] content) throws IOException {
        Path target = bucket.getCorsFile().toPath();
        Path temporaryFile = Files.createTempFile(bucket.getFolder().toPath(), "$cors", ".tmp");
        try {
            Files.write(temporaryFile, content);
            try {
                Files.move(temporaryFile,
                           target,
                           StandardCopyOption.REPLACE_EXISTING,
                           StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException exception) {
                Files.move(temporaryFile, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(temporaryFile);
        }
    }

    /**
     * Refuses a configuration which cannot be read with <tt>MalformedXML</tt>.
     */
    private void answerMalformed(WebContext webContext, Bucket bucket, @Nullable String key, String message) {
        errorSynthesizer.synthesiseError(webContext,
                                         bucket.getName(),
                                         key,
                                         S3ErrorCode.MalformedXML,
                                         message);
    }

    /**
     * Refuses a preflight request with <tt>AccessForbidden</tt>, as S3 does for all of its CORS refusals.
     */
    private void answerForbidden(WebContext webContext, String bucketName, @Nullable String key, String message) {
        errorSynthesizer.synthesiseError(webContext, bucketName, key, S3ErrorCode.AccessForbidden, message);
    }
}
