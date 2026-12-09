/*
 * Made with all the love in the world
 * by scireum in Stuttgart, Germany
 *
 * Copyright by scireum GmbH
 * https://www.scireum.de - info@scireum.de
 */

package ninja.cors;

import io.netty.handler.codec.http.HttpHeaderNames;
import ninja.S3Dispatcher;
import sirius.kernel.commons.PriorityCollector;
import sirius.kernel.commons.Strings;
import sirius.kernel.di.std.Part;
import sirius.kernel.di.std.Register;
import sirius.web.http.WebContext;
import sirius.web.http.WebDispatcher;

/**
 * Resolves the CORS origin of a request before any other dispatcher does.
 * <p>
 * Sirius resolves a request's CORS origin in the {@link sirius.web.controller.ControllerDispatcher} and lets the first
 * dispatcher to resolve one win. As that dispatcher would reflect any origin (and thus also answer foreign origins),
 * the origin for a bucket's own CORS configuration has to be determined first. This dispatcher runs ahead of the
 * controller dispatcher for that reason and only resolves the origin - the request itself is still handled by
 * {@link S3Dispatcher}.
 * <p>
 * A request which is answered through {@link WebDispatcher#preparePreDispatch(WebContext) pre-dispatching} never
 * reaches this dispatcher. The origin for such a request is resolved by {@link S3Dispatcher} itself, right before the
 * handler runs.
 */
@Register(classes = {WebDispatcher.class, CorsOriginDispatcher.class})
public class CorsOriginDispatcher implements WebDispatcher {

    /**
     * Runs ahead of the controller dispatcher, which resolves a CORS origin with priority 110.
     */
    private static final int PRIORITY = PriorityCollector.DEFAULT_PRIORITY;

    @Part
    private CorsHandler corsHandler;

    @Override
    public int getPriority() {
        return PRIORITY;
    }

    @Override
    public DispatchDecision dispatch(WebContext webContext) {
        if (Strings.isFilled(webContext.getHeader(HttpHeaderNames.ORIGIN))) {
            // The UI and its API do not belong to any bucket. Resolving them without a bucket denies every origin on
            // purpose: otherwise the controller dispatcher would fall back to reflecting any origin, as CORS is
            // enabled globally. Note that "ui" and ".api" are no valid bucket names, so they must not be taken for one.
            String bucketName =
                    S3Dispatcher.isUiOrApiRequest(webContext) ? null : S3Dispatcher.determineBucketName(webContext);
            corsHandler.resolveOrigin(webContext, bucketName);
        }

        return DispatchDecision.CONTINUE;
    }
}
