/*
 * Made with all the love in the world
 * by scireum in Stuttgart, Germany
 *
 * Copyright by scireum GmbH
 * https://www.scireum.de - info@scireum.de
 */

package ninja;

import com.google.common.collect.ImmutableSet;
import com.google.common.io.ByteStreams;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import ninja.cors.CorsHandler;
import ninja.errors.S3ErrorCode;
import ninja.errors.S3ErrorSynthesizer;
import ninja.queries.S3QueryProcessor;
import sirius.kernel.commons.Callback;
import sirius.kernel.commons.Strings;
import sirius.kernel.commons.Tuple;
import sirius.kernel.commons.Value;
import sirius.kernel.di.GlobalContext;
import sirius.kernel.di.std.Part;
import sirius.kernel.di.std.Register;
import sirius.kernel.health.Exceptions;
import sirius.kernel.health.Log;
import sirius.web.http.InputStreamHandler;
import sirius.web.http.WebContext;
import sirius.web.http.WebDispatcher;

import java.io.IOException;
import java.net.InetAddress;
import java.time.ZoneOffset;
import java.time.chrono.IsoChronology;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.Iterator;
import java.util.Locale;
import java.util.Set;

/**
 * Handles S3 API Calls.
 */
@Register(classes = {WebDispatcher.class, S3Dispatcher.class})
public class S3Dispatcher implements WebDispatcher {

    /**
     * Names the parameter which addresses the multipart uploads of a bucket.
     */
    private static final String PARAMETER_UPLOADS = "uploads";

    /**
     * Names the parameter which states the number of a part of a multipart upload.
     */
    private static final String PARAMETER_PART_NUMBER = "partNumber";

    /**
     * Logger for S3 dispatcher operations including session tokens.
     */
    protected static final Log LOG = Log.get("s3dispatcher");

    private static final String UI_PATH = "ui";
    private static final String UI_PATH_PREFIX = "ui/";
    private static final String API_PATH_PREFIX = ".api/";

    static final String HTTP_HEADER_NAME_ETAG = "ETag";
    static final String HTTP_HEADER_NAME_CONTENT_TYPE = "Content-Type";
    static final String CONTENT_TYPE_XML = "application/xml";
    static final String RESPONSE_BUCKET = "Bucket";
    static final String ERROR_BUCKET_DOES_NOT_EXIST = "Bucket does not exist";
    static final String ERROR_PRECONDITION_FAILED = "At least one of the pre-conditions you specified did not hold.";
    static final String ERROR_FILE_SYSTEM_ACCESS =
            "General problems accessing the file system — Permissions set correctly?";
    static final String AMAZON_HEADER_PREFIX = "x-amz-";

    /**
     * Names the parameters which refine a listing, and are therefore no sub-resource even if sent without a value.
     */
    private static final Set<String> LISTING_PARAMETERS = Set.of("prefix",
                                                                 "delimiter",
                                                                 "marker",
                                                                 "max-keys",
                                                                 "encoding-type",
                                                                 "start-after",
                                                                 "continuation-token",
                                                                 "fetch-owner",
                                                                 "key-marker",
                                                                 "upload-id-marker",
                                                                 "max-uploads");

    private static class S3Request {

        private String uri;

        private String bucket;

        private String key;

        private String query;
    }

    @Part
    private static GlobalContext globalContext;

    @Part
    private S3ErrorSynthesizer errorSynthesizer;

    @Part
    private S3Responder responder;

    @Part
    private RequestAuthenticator authenticator;

    @Part
    private BucketHandler bucketHandler;

    @Part
    private ObjectHandler objectHandler;

    @Part
    private PostObjectHandler postObjectHandler;

    @Part
    private MultipartUploadHandler multipartUploadHandler;

    @Part
    private CorsHandler corsHandler;

    /**
     * ISO 8601 date/time formatter.
     */
    public static final DateTimeFormatter ISO8601_INSTANT =
            new DateTimeFormatterBuilder().appendPattern("yyyy-MM-dd'T'HH:mm:ss'Z'")
                                          .toFormatter()
                                          .withLocale(Locale.ENGLISH)
                                          .withChronology(IsoChronology.INSTANCE)
                                          .withZone(ZoneOffset.ofHours(0));

    private static final ImmutableSet<String> DOMAINS;

    static {
        ImmutableSet.Builder<String> builder = ImmutableSet.builder();
        builder.add(".localhost");
        builder.add(".127.0.0.1");

        try {
            InetAddress myself = InetAddress.getLocalHost();
            builder.add('.' + myself.getHostAddress());
            builder.add('.' + myself.getHostName());
            builder.add('.' + myself.getCanonicalHostName());
        } catch (Exception exception) {
            // reaching this point, we failed to resolve the local host name. tant pis.
            Exceptions.ignore(exception);
        }

        DOMAINS = builder.build();
    }

    @Part
    private Storage storage;

    @Part
    private Aws4HashCalculator aws4HashCalculator;

    @Override
    public int getPriority() {
        return 800;
    }

    @Override
    public Callback<WebContext> preparePreDispatch(WebContext webContext) {
        S3Request request = parseRequest(webContext);

        // Invalid bucket names are answered by dispatch(...), as are queries once their body has arrived. Preflight
        // requests are answered there as well, as they must not be routed to an object handler.
        if (isUiOrApiRequest(request)
            || hasInvalidBucketName(request)
            || isQueryAnsweredAfterBody(request)
            || HttpMethod.OPTIONS.equals(webContext.getRequest().method())) {
            return null;
        }

        if (isFormUpload(webContext)) {
            webContext.setContentHandler(createInputStreamHandler(webContext));
        }

        if (Strings.isEmpty(request.bucket) || Strings.isEmpty(request.key)) {
            return null;
        }

        Bucket bucket = storage.getBucket(request.bucket);
        if (!bucket.exists() && !storage.isAutocreateBuckets()) {
            return null;
        }

        InputStreamHandler handler = createInputStreamHandler(webContext);
        webContext.setContentHandler(handler);
        return req -> {
            try {
                corsHandler.resolveOrigin(req, request.bucket);
                writeObject(req, request.bucket, request.key, handler);
            } catch (Exception exception) {
                answerUnexpectedError(req, exception);
            }
        };
    }

    private InputStreamHandler createInputStreamHandler(WebContext webContext) {
        if (aws4HashCalculator.supports(webContext)
            && HttpMethod.PUT.equals(webContext.getRequest().method())
            && webContext.getHeader("x-amz-decoded-content-length") != null) {
            // We have to pass the web context to the handler, as it is necessary to access the request
            return new SignedChunkHandler(webContext);
        } else {
            return new InputStreamHandler();
        }
    }

    @Override
    public DispatchDecision dispatch(WebContext webContext) throws Exception {
        S3Request request = parseRequest(webContext);

        if (isUiOrApiRequest(request)) {
            return DispatchDecision.CONTINUE;
        }

        if (hasInvalidBucketName(request)) {
            errorSynthesizer.synthesiseError(webContext,
                                             null,
                                             null,
                                             S3ErrorCode.InvalidBucketName,
                                             "The specified bucket is not valid.");
            return DispatchDecision.DONE;
        }

        try {
            if (isPreflight(webContext, request)) {
                return dispatchPreflight(webContext, request);
            }

            corsHandler.resolveOrigin(webContext, request.bucket);
            return dispatchRequest(webContext, request);
        } catch (Exception exception) {
            answerUnexpectedError(webContext, exception);
            return DispatchDecision.DONE;
        }
    }

    /**
     * Answers a CORS preflight request.
     * <p>
     * A preflight request is answered right here and never reaches a handler, so that it can neither read nor change
     * anything. One which addresses no bucket is refused, as CORS is configured per bucket.
     *
     * @param webContext the request to process
     * @param request    the bucket and key the request addresses
     * @return {@link DispatchDecision#DONE}, as the request is always answered
     */
    private DispatchDecision dispatchPreflight(WebContext webContext, S3Request request) {
        if (Strings.isEmpty(request.bucket)) {
            errorSynthesizer.synthesiseError(webContext,
                                             null,
                                             null,
                                             S3ErrorCode.InvalidRequest,
                                             "CORS preflight requests have to address a bucket.");
            return DispatchDecision.DONE;
        }

        corsHandler.handlePreflight(webContext, request.bucket, request.key);
        return DispatchDecision.DONE;
    }

    private boolean hasInvalidBucketName(S3Request request) {
        return Strings.isFilled(request.bucket) && !Bucket.isValidName(request.bucket);
    }

    /**
     * Determines if the request is to be answered as a CORS preflight request.
     * <p>
     * Like S3, every <tt>OPTIONS</tt> request to a bucket or an object is taken for one, even without any CORS
     * header: it is then refused for its missing <tt>Origin</tt>. An <tt>OPTIONS</tt> request which addresses no
     * bucket is only taken for a preflight request if it carries a CORS header, and keeps answering
     * <tt>MethodNotAllowed</tt> otherwise.
     */
    private boolean isPreflight(WebContext webContext, S3Request request) {
        if (!HttpMethod.OPTIONS.equals(webContext.getRequest().method())) {
            return false;
        }

        return Strings.isFilled(request.bucket)
               || Strings.isFilled(webContext.getHeader("Origin"))
               || Strings.isFilled(webContext.getHeader("Access-Control-Request-Method"));
    }

    /**
     * Determines if the request addresses the web UI or its API instead of the S3 API.
     * <p>
     * The UI is served at <tt>/ui</tt> and below it, its API below <tt>/.api/</tt>.
     */
    private static boolean isUiOrApiRequest(S3Request request) {
        return request.uri.equals(UI_PATH) || request.uri.startsWith(UI_PATH_PREFIX) || request.uri.startsWith(
                API_PATH_PREFIX);
    }

    /**
     * Determines if the given request addresses the web UI or its API instead of the S3 API.
     *
     * @param webContext the HTTP request to check
     * @return <tt>true</tt> if the request is served by the UI or its API, <tt>false</tt> otherwise
     */
    public static boolean isUiOrApiRequest(WebContext webContext) {
        return isUiOrApiRequest(parseRequest(webContext));
    }

    /**
     * Determines if the request addresses a sub-resource which is processed by dispatch(...) once the body of the
     * request has arrived.
     * <p>
     * Initiating a multipart upload and deleting several objects are excepted, as they are routed like requests to
     * objects.
     */
    private boolean isQueryAnsweredAfterBody(S3Request request) {
        return Strings.isFilled(request.query)
               && !Strings.areEqual(request.query, PARAMETER_UPLOADS)
               && !Strings.areEqual(request.query, "delete");
    }

    /**
     * Determines if the request is a browser-based upload, i.e. a POST of a form which carries a policy.
     */
    private boolean isFormUpload(WebContext webContext) {
        if (!HttpMethod.POST.equals(webContext.getRequest().method())) {
            return false;
        }
        String contentType = webContext.getHeader(HttpHeaderNames.CONTENT_TYPE);
        return contentType != null && contentType.toLowerCase(Locale.ROOT).startsWith("multipart/form-data") && (
                webContext.hasParameter("policy")
                || webContext.hasParameter("Policy"));
    }

    /**
     * Answers a request which failed for a reason no handler has foreseen.
     * <p>
     * Clients of S3 expect an error in XML, where the error page of the web server would only confuse them.
     */
    private void answerUnexpectedError(WebContext webContext, Exception exception) {
        String message = Exceptions.handle(LOG, exception).getMessage();
        if (!webContext.isResponseCommitted()) {
            errorSynthesizer.synthesiseError(webContext, null, null, S3ErrorCode.InternalError, message);
        }
    }

    private DispatchDecision dispatchRequest(WebContext webContext, S3Request request) throws IOException {
        if (isListMultipartUploads(webContext, request)) {
            multipartUploadHandler.listMultipartUploads(webContext, request.bucket);
            return DispatchDecision.DONE;
        }

        if (Strings.isFilled(request.query)) {
            forwardQueryToProcessor(webContext, request);
            return DispatchDecision.DONE;
        }

        if (Strings.isEmpty(request.bucket)) {
            if (authenticator.checkSignatureIfPresent(webContext)) {
                bucketHandler.listBuckets(webContext);
            }
            return DispatchDecision.DONE;
        }

        if (Strings.isEmpty(request.key)) {
            if (isFormUpload(webContext)) {
                request.query = "presigned-post";
                forwardQueryToProcessor(webContext, request);
            } else {
                bucketHandler.bucket(webContext, request.bucket);
            }
            return DispatchDecision.DONE;
        }

        Bucket bucket = storage.getBucket(request.bucket);
        if (!bucket.exists() && !storage.isAutocreateBuckets()) {
            return DispatchDecision.CONTINUE;
        }

        readObject(webContext, request.bucket, request.key);
        return DispatchDecision.DONE;
    }

    /**
     * Determines if the given request is <tt>GET /bucket?uploads</tt>.
     * <p>
     * This is checked via the parameter instead of {@link S3Request#query}, as clients are free to send
     * <tt>uploads</tt> after other parameters such as <tt>prefix</tt>.
     */
    private boolean isListMultipartUploads(WebContext webContext, S3Request request) {
        return HttpMethod.GET.equals(webContext.getRequest().method())
               && isBucketRequest(request)
               && webContext.hasParameter(PARAMETER_UPLOADS)
               && !isQueryForProcessor(request);
    }

    private boolean isBucketRequest(S3Request request) {
        return Strings.isFilled(request.bucket) && Strings.isEmpty(request.key);
    }

    /**
     * Determines if the request leads with a parameter other than <tt>uploads</tt> for which a
     * {@link S3QueryProcessor} exists, such as <tt>acl</tt>, which then takes precedence.
     */
    private boolean isQueryForProcessor(S3Request request) {
        return Strings.isFilled(request.query)
               && !Strings.areEqual(request.query, PARAMETER_UPLOADS)
               && globalContext.getPart(request.query, S3QueryProcessor.class) != null;
    }

    /**
     * Returns the effective URI.
     * <p>
     * As we have to support legacy URIs which have an <tt>/s3</tt> prefix, we cut this here, and
     * also the first "/" and only return the effective URI to process.
     *
     * @param uri the requested URI
     * @return the effective URI to process
     */
    public static String getEffectiveURI(String uri) {
        if (uri.startsWith("/s3")) {
            uri = uri.substring(3);
        }
        if (uri.startsWith("/")) {
            uri = uri.substring(1);
        }

        return uri;
    }

    /**
     * Determines the bucket a request addresses, without interpreting the rest of the request.
     *
     * @param webContext the request to inspect
     * @return the name of the addressed bucket, which may be empty if the request addresses the service itself
     */
    public static String determineBucketName(WebContext webContext) {
        return parseRequest(webContext).bucket;
    }

    /**
     * Parses a S3 request from the given HTTP request.
     *
     * @param webContext the HTTP request to parse.
     * @return a structured {@link S3Request}.
     */
    private static S3Request parseRequest(WebContext webContext) {
        String uri = getEffectiveURI(webContext.getRequestedURI());

        // We treat the first parameter without value as query string, unless it is one which merely refines a
        // listing. Clients send these without value as well, e.g. "?prefix=&max-keys=10".
        Iterator<String> parameterIterator = webContext.getParameterNames().iterator();
        String firstParameter = parameterIterator.hasNext() ? parameterIterator.next() : null;
        String query = Strings.isFilled(firstParameter)
                       && Strings.isEmpty(webContext.getParameter(firstParameter))
                       && !LISTING_PARAMETERS.contains(firstParameter) ? firstParameter : null;

        // chop off potential port from host
        Tuple<String, String> hostAndPort = Strings.split(webContext.getHeader("Host"), ":");
        String host = hostAndPort.getFirst();

        // check whether the host contains a subdomain by matching against the list of local domains
        if (Strings.isFilled(host)) {
            for (String domain : DOMAINS) {
                int length = host.length() - domain.length();
                if (host.endsWith(domain) && length > 0) {
                    S3Request request = new S3Request();
                    request.bucket = host.substring(0, length);
                    request.key = uri;
                    request.uri = request.bucket + "/" + request.key;
                    request.query = query;
                    return request;
                }
            }
        }

        Tuple<String, String> bucketAndKey = Strings.split(uri, "/");

        S3Request request = new S3Request();
        request.bucket = bucketAndKey.getFirst();
        request.key = bucketAndKey.getSecond();
        request.uri = uri;
        request.query = query;
        return request;
    }

    private void forwardQueryToProcessor(WebContext webContext, S3Request request) {
        Bucket bucket = storage.getBucket(request.bucket);
        if (!bucket.exists()) {
            errorSynthesizer.synthesiseError(webContext,
                                             bucket.getName(),
                                             request.key,
                                             S3ErrorCode.NoSuchBucket,
                                             ERROR_BUCKET_DOES_NOT_EXIST);
            return;
        }

        if (!authenticator.objectCheckAuth(webContext, bucket, request.key)) {
            return;
        }

        S3QueryProcessor processor = globalContext.getPart(request.query, S3QueryProcessor.class);
        if (processor != null) {
            processor.processQuery(webContext, bucket, request.key, request.query);
        } else {
            Log.BACKGROUND.WARN("Received unknown query '%s'.", request.query);
            errorSynthesizer.synthesiseError(webContext,
                                             request.bucket,
                                             request.key,
                                             S3ErrorCode.NotImplemented,
                                             String.format("Received unknown query '%s'.", request.query));
        }
    }

    /**
     * Dispatching method handling all object specific calls which either read or delete the object but do not provide
     * any data.
     *
     * @param webContext the context describing the current request
     * @param bucketName the name of the bucket which contains the object (must exist)
     * @param key        the key of the object of interest
     * @throws IOException in case of IO errors and there like
     */
    private void readObject(WebContext webContext, String bucketName, String key) throws IOException {
        Bucket bucket = storage.getBucket(bucketName);
        String uploadId = webContext.get("uploadId").asString();

        if (!checkObjectRequest(webContext, bucket, key)) {
            return;
        }

        HttpMethod method = webContext.getRequest().method();
        if (HttpMethod.HEAD.equals(method)) {
            objectHandler.getObject(webContext, bucket, key, false);
        } else if (HttpMethod.GET.equals(method)) {
            if (Strings.isFilled(uploadId)) {
                multipartUploadHandler.getPartList(webContext, bucket, key, uploadId);
            } else {
                objectHandler.getObject(webContext, bucket, key, true);
            }
        } else if (HttpMethod.DELETE.equals(method)) {
            if (Strings.isFilled(uploadId)) {
                multipartUploadHandler.abortMultipartUpload(webContext, bucket, key, uploadId);
            } else {
                objectHandler.deleteObject(webContext, bucket, key);
            }
        } else {
            responder.signalMethodNotAllowed(webContext, bucket.getName(), key);
        }
    }

    /**
     * Dispatching method handling all object specific calls which write / provide data.
     *
     * @param webContext the context describing the current request
     * @param bucketName the name of the bucket which contains the object (must exist)
     * @param key        the key of the object of interest
     * @param in         the data to process
     * @throws IOException in case of IO errors and there like
     */
    private void writeObject(WebContext webContext, String bucketName, String key, InputStreamHandler in)
            throws IOException {
        Bucket bucket = storage.getBucket(bucketName);
        String uploadId = webContext.get("uploadId").asString();

        if (!checkObjectRequest(webContext, bucket, key)) {
            return;
        }

        HttpMethod method = webContext.getRequest().method();
        if (HttpMethod.PUT.equals(method)) {
            writeObjectByPut(webContext, bucket, key, uploadId, in);
        } else if (HttpMethod.POST.equals(method)) {
            writeObjectByPost(webContext, bucket, key, uploadId, in);
        } else {
            responder.signalMethodNotAllowed(webContext, bucket.getName(), key);
        }
    }

    /**
     * Handles a PUT to an object, which stores it, copies another one onto it, or stores a part of a multipart
     * upload.
     */
    private void writeObjectByPut(WebContext webContext,
                                  Bucket bucket,
                                  String key,
                                  String uploadId,
                                  InputStreamHandler in) throws IOException {
        Value copy = webContext.getHeaderValue("x-amz-copy-source");
        if (webContext.hasParameter(PARAMETER_PART_NUMBER) != Strings.isFilled(uploadId)) {
            // Without this check, a part lacking its upload ID would be stored as the object itself.
            ByteStreams.exhaust(in);
            responder.signalObjectError(webContext,
                                        bucket.getName(),
                                        key,
                                        S3ErrorCode.InvalidArgument,
                                        "Uploading a part requires both partNumber and uploadId.");
        } else if (webContext.hasParameter(PARAMETER_PART_NUMBER)) {
            // PUT /bucket/key?uploadId=X&partNumber=Y - Upload part in S3 Multipart Upload
            String partNumber = webContext.get(PARAMETER_PART_NUMBER).asString();
            if (copy.isFilled()) {
                multipartUploadHandler.uploadPartCopy(webContext,
                                                      bucket,
                                                      key,
                                                      uploadId,
                                                      partNumber,
                                                      copy.asString(),
                                                      in);
            } else {
                multipartUploadHandler.uploadPart(webContext, bucket, key, uploadId, partNumber, in);
            }
        } else if (copy.isFilled()) {
            objectHandler.copyObject(webContext, bucket, key, copy.asString());
        } else {
            objectHandler.putObject(webContext, bucket, key, in);
        }
    }

    /**
     * Handles a POST to an object, which initiates or completes a multipart upload, or is a browser-based upload.
     */
    private void writeObjectByPost(WebContext webContext,
                                   Bucket bucket,
                                   String key,
                                   String uploadId,
                                   InputStreamHandler in) throws IOException {
        // S3 Multipart Upload API endpoints (different from Browser-Based Presigned POST)
        if (webContext.hasParameter(PARAMETER_UPLOADS)) {
            // POST /bucket/key?uploads - Initiate Multipart Upload
            multipartUploadHandler.startMultipartUpload(webContext, bucket, key);
        } else if (Strings.isFilled(uploadId)) {
            // POST /bucket/key?uploadId=X - Complete Multipart Upload
            multipartUploadHandler.completeMultipartUpload(webContext, bucket, key, uploadId, in);
        } else {
            // POST /bucket/key - Policy-based POST upload (with key in URL)
            postObjectHandler.handlePostObject(webContext, bucket, key, in);
        }
    }

    private boolean checkObjectRequest(WebContext webContext, Bucket bucket, String id) {
        if (Strings.isEmpty(id)) {
            responder.signalObjectError(webContext,
                                        bucket.getName(),
                                        id,
                                        S3ErrorCode.NoSuchKey,
                                        "Please provide an object id.");
            return false;
        }
        if (!StoredObject.isStorableKey(id)) {
            responder.signalObjectError(webContext,
                                        bucket.getName(),
                                        id,
                                        S3ErrorCode.KeyTooLongError,
                                        "Your key is too long");
            return false;
        }
        if (!authenticator.objectCheckAuth(webContext, bucket, id)) {
            return false;
        }

        if (!bucket.exists()) {
            if (storage.isAutocreateBuckets()) {
                if (!bucket.create()) {
                    responder.signalObjectError(webContext,
                                                bucket.getName(),
                                                id,
                                                S3ErrorCode.InternalError,
                                                ERROR_FILE_SYSTEM_ACCESS);
                    return false;
                }
            } else {
                responder.signalObjectError(webContext,
                                            bucket.getName(),
                                            id,
                                            S3ErrorCode.NoSuchBucket,
                                            ERROR_BUCKET_DOES_NOT_EXIST);
                return false;
            }
        }
        return true;
    }
}
