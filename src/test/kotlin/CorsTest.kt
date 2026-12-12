/*
 * Made with all the love in the world
 * by scireum in Stuttgart, Germany
 *
 * Copyright by scireum GmbH
 * https://www.scireum.de - info@scireum.de
 */

import BaseSdkSupportTest.Companion.ACCESS_KEY
import BaseSdkSupportTest.Companion.ENDPOINT
import BaseSdkSupportTest.Companion.SECRET_ACCESS_KEY
import BaseSdkSupportTest.Companion.assertS3Error
import BaseSdkSupportTest.Companion.cleanupBuckets
import BaseSdkSupportTest.Companion.createBucket
import BaseSdkSupportTest.Companion.getPresigner
import BaseSdkSupportTest.Companion.putObjectWithContent
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import sirius.kernel.SiriusExtension
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.S3Configuration
import software.amazon.awssdk.services.s3.model.BucketCannedACL
import software.amazon.awssdk.services.s3.model.CORSRule
import java.net.HttpURLConnection
import java.net.URI
import java.time.Duration
import java.time.Instant
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

@ExtendWith(SiriusExtension::class)
class CorsTest {

    @Test
    fun `CORS configuration can be stored, read and deleted`() {
        createClient().use { client ->
            client.createBucket { it.bucket(BUCKET).acl(BucketCannedACL.PUBLIC_READ_WRITE) }
            assertS3Error("NoSuchCORSConfiguration") { client.getBucketCors { it.bucket(BUCKET) } }

            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(
                        CORSRule.builder()
                            .allowedOrigins("https://app.example.com")
                            .allowedMethods("GET", "PUT")
                            .allowedHeaders("Content-Type", "x-amz-*")
                            .exposeHeaders("ETag")
                            .maxAgeSeconds(3000)
                            .id("rule-1")
                            .build()
                    )
                }
            }

            val rules = client.getBucketCors { it.bucket(BUCKET) }.corsRules()
            assertEquals(1, rules.size)
            assertEquals(listOf("https://app.example.com"), rules[0].allowedOrigins())
            assertEquals(listOf("GET", "PUT"), rules[0].allowedMethods())
            assertEquals(listOf("Content-Type", "x-amz-*"), rules[0].allowedHeaders())
            assertEquals(listOf("ETag"), rules[0].exposeHeaders())
            assertEquals(3000, rules[0].maxAgeSeconds())
            assertEquals("rule-1", rules[0].id())

            // a client must not cache the configuration, as it may change at any time
            val rawConfiguration = send("GET", "/$BUCKET?cors")
            assertEquals(200, rawConfiguration.status)
            assertEquals("no-cache, max-age=0", rawConfiguration.header("Cache-Control"))

            client.deleteBucketCors { it.bucket(BUCKET) }
            assertS3Error("NoSuchCORSConfiguration") { client.getBucketCors { it.bucket(BUCKET) } }

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `CORS configurations are validated like S3`() {
        createClient().use { client ->
            client.createBucket { it.bucket(BUCKET).acl(BucketCannedACL.PUBLIC_READ_WRITE) }

            val malformed = send("PUT", "/$BUCKET?cors", body = "<CORSConfiguration><CORSRule>")
            assertEquals(400, malformed.status)
            assertEquals("MalformedXML", malformed.errorCode())

            val missingMethod = send(
                "PUT",
                "/$BUCKET?cors",
                body = corsXml(corsRule(listOf("*"), emptyList()))
            )
            assertEquals(400, missingMethod.status)
            assertEquals("MalformedXML", missingMethod.errorCode())

            val unsupportedMethod = send(
                "PUT",
                "/$BUCKET?cors",
                body = corsXml(corsRule(listOf("*"), listOf("PATCH")))
            )
            assertEquals(400, unsupportedMethod.status)
            assertEquals("InvalidRequest", unsupportedMethod.errorCode())

            val twoWildcards = send(
                "PUT",
                "/$BUCKET?cors",
                body = corsXml(corsRule(listOf("http://*.*.com"), listOf("GET")))
            )
            assertEquals(400, twoWildcards.status)
            assertEquals("InvalidRequest", twoWildcards.errorCode())

            val tooManyRules = (1..101).joinToString("") { corsRule(listOf("*"), listOf("GET")) }
            val tooMany = send("PUT", "/$BUCKET?cors", body = corsXml(tooManyRules))
            assertEquals(400, tooMany.status)
            assertEquals("InvalidRequest", tooMany.errorCode())

            val negativeMaxAge = send(
                "PUT",
                "/$BUCKET?cors",
                body = corsXml(corsRule(listOf("*"), listOf("GET"), maxAgeSeconds = -1))
            )
            assertEquals(400, negativeMaxAge.status)
            assertEquals("InvalidRequest", negativeMaxAge.errorCode())

            assertS3Error("NoSuchCORSConfiguration") { client.getBucketCors { it.bucket(BUCKET) } }

            // S3 documents no upper limit for MaxAgeSeconds, so large values must be accepted
            val largeMaxAge = send(
                "PUT",
                "/$BUCKET?cors",
                body = corsXml(corsRule(listOf("*"), listOf("GET"), maxAgeSeconds = 604800))
            )
            assertEquals(200, largeMaxAge.status)

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `Empty CORS elements are accepted like S3 does and match nothing`() {
        createClient().use { client ->
            client.createBucket { it.bucket(BUCKET).acl(BucketCannedACL.PUBLIC_READ_WRITE) }
            putObjectWithContent(client, BUCKET, KEY, "Test")
            val origin = "https://app.example.com"

            val emptyOrigin = send(
                "PUT",
                "/$BUCKET?cors",
                body = corsXml("<CORSRule><AllowedOrigin/><AllowedMethod>GET</AllowedMethod></CORSRule>")
            )
            assertEquals(200, emptyOrigin.status)
            assertEquals(listOf(""), client.getBucketCors { it.bucket(BUCKET) }.corsRules().single().allowedOrigins())

            val refused = preflight("GET", origin)
            assertEquals(403, refused.status)
            assertTrue(refused.body.contains("CORSResponse: This CORS request is not allowed."))
            assertNull(
                send("GET", "/$BUCKET/$KEY", headers = mapOf("Origin" to origin)).header("Access-Control-Allow-Origin")
            )

            val emptyHeaders = send(
                "PUT",
                "/$BUCKET?cors",
                body = corsXml(
                    "<CORSRule><AllowedOrigin>$origin</AllowedOrigin><AllowedMethod>GET</AllowedMethod>" +
                    "<AllowedHeader> </AllowedHeader><ExposeHeader></ExposeHeader>" +
                    "<ExposeHeader>x-amz-meta-shape</ExposeHeader></CORSRule>"
                )
            )
            assertEquals(200, emptyHeaders.status)

            // an empty ExposeHeader names no header, so it must not show up as an empty entry
            val allowed = preflight("GET", origin)
            assertEquals(200, allowed.status)
            assertEquals("x-amz-meta-shape", allowed.header("Access-Control-Expose-Headers"))
            val actual = send("GET", "/$BUCKET/$KEY", headers = mapOf("Origin" to origin))
            assertEquals("ETag, x-amz-meta-shape", actual.header("Access-Control-Expose-Headers"))

            // an empty AllowedHeader allows no header at all
            val withHeader = send(
                "OPTIONS",
                "/$BUCKET",
                headers = mapOf(
                    "Origin" to origin,
                    "Access-Control-Request-Method" to "GET",
                    "Access-Control-Request-Headers" to "content-type"
                )
            )
            assertEquals(403, withHeader.status)
            assertEquals("AccessForbidden", withHeader.errorCode())

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `CORS preflight is answered with the matching rule`() {
        createClient().use { client ->
            createBucket(client, BUCKET)
            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(
                        CORSRule.builder()
                            .allowedOrigins("https://app.example.com", "http://*.example.org")
                            .allowedMethods("GET", "PUT")
                            .allowedHeaders("Content-Type", "x-amz-*")
                            .exposeHeaders("ETag")
                            .maxAgeSeconds(3000)
                            .build()
                    )
                }
            }

            val response = send(
                "OPTIONS",
                "/$BUCKET/$KEY",
                headers = mapOf(
                    "Origin" to "https://app.example.com",
                    "Access-Control-Request-Method" to "GET",
                    "Access-Control-Request-Headers" to "content-type, x-amz-meta-shape"
                )
            )
            assertEquals(200, response.status)
            assertEquals("https://app.example.com", response.header("Access-Control-Allow-Origin"))
            assertEquals("GET, PUT", response.header("Access-Control-Allow-Methods"))
            assertEquals("content-type, x-amz-meta-shape", response.header("Access-Control-Allow-Headers"))
            assertEquals("ETag", response.header("Access-Control-Expose-Headers"))
            assertEquals("3000", response.header("Access-Control-Max-Age"))
            assertEquals("true", response.header("Access-Control-Allow-Credentials"))
            val vary = response.headers.entries.filter { it.key.equals("Vary", ignoreCase = true) }
                .flatMap { it.value }
                .flatMap { it.split(",") }
                .map { it.trim() }
            assertEquals(1, vary.count { it == "Origin" })
            assertTrue(vary.contains("Access-Control-Request-Method"))
            assertTrue(vary.contains("Access-Control-Request-Headers"))

            val wildcardOrigin = send(
                "OPTIONS",
                "/$BUCKET/$KEY",
                headers = mapOf(
                    "Origin" to "http://files.example.org",
                    "Access-Control-Request-Method" to "PUT"
                )
            )
            assertEquals(200, wildcardOrigin.status)
            assertEquals("http://files.example.org", wildcardOrigin.header("Access-Control-Allow-Origin"))

            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(CORSRule.builder().allowedOrigins("*").allowedMethods("GET").build())
                }
            }
            val anyOrigin = send(
                "OPTIONS",
                "/$BUCKET/$KEY",
                headers = mapOf(
                    "Origin" to "https://anywhere.example",
                    "Access-Control-Request-Method" to "GET"
                )
            )
            assertEquals(200, anyOrigin.status)
            assertEquals("*", anyOrigin.header("Access-Control-Allow-Origin"))

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `CORS preflight is refused when no rule matches`() {
        createClient().use { client ->
            createBucket(client, BUCKET)

            val noConfiguration = preflight("GET", "https://app.example.com")
            assertEquals(403, noConfiguration.status)
            assertEquals("AccessForbidden", noConfiguration.errorCode())
            assertTrue(noConfiguration.body.contains("CORSResponse: CORS is not enabled for this bucket."))

            val noConfigurationAndNoMethod =
                send("OPTIONS", "/$BUCKET", headers = mapOf("Origin" to "https://app.example.com"))
            assertEquals(403, noConfigurationAndNoMethod.status)
            assertEquals("AccessForbidden", noConfigurationAndNoMethod.errorCode())
            assertTrue(noConfigurationAndNoMethod.body.contains("CORSResponse: CORS is not enabled for this bucket."))

            val missingBucket = send(
                "OPTIONS",
                "/cors-missing-bucket/$KEY",
                headers = mapOf("Origin" to "https://app.example.com", "Access-Control-Request-Method" to "GET")
            )
            assertEquals(403, missingBucket.status)
            assertEquals("AccessForbidden", missingBucket.errorCode())
            assertTrue(missingBucket.body.contains("CORSResponse: Bucket not found"))

            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(
                        CORSRule.builder()
                            .allowedOrigins("https://app.example.com")
                            .allowedMethods("GET")
                            .allowedHeaders("Content-Type")
                            .build()
                    )
                }
            }

            val wrongOrigin = preflight("GET", "https://evil.example")
            assertEquals(403, wrongOrigin.status)
            assertEquals("AccessForbidden", wrongOrigin.errorCode())

            val wrongMethod = preflight("DELETE", "https://app.example.com")
            assertEquals(403, wrongMethod.status)
            assertEquals("AccessForbidden", wrongMethod.errorCode())

            val forbiddenHeader = send(
                "OPTIONS",
                "/$BUCKET",
                headers = mapOf(
                    "Origin" to "https://app.example.com",
                    "Access-Control-Request-Method" to "GET",
                    "Access-Control-Request-Headers" to "x-not-allowed"
                )
            )
            assertEquals(403, forbiddenHeader.status)
            assertEquals("AccessForbidden", forbiddenHeader.errorCode())

            assertTrue(wrongOrigin.body.contains("CORSResponse: This CORS request is not allowed."))

            val missingMethod = send("OPTIONS", "/$BUCKET", headers = mapOf("Origin" to "https://app.example.com"))
            assertEquals(403, missingMethod.status)
            assertEquals("AccessForbidden", missingMethod.errorCode())
            assertTrue(missingMethod.body.contains("CORSResponse: This CORS request is not allowed."))

            val missingOrigin = send("OPTIONS", "/$BUCKET", headers = mapOf("Access-Control-Request-Method" to "GET"))
            assertEquals(400, missingOrigin.status)
            assertEquals("BadRequest", missingOrigin.errorCode())
            assertTrue(missingOrigin.body.contains("Insufficient information. Origin request header needed."))

            val plainOptions = send("OPTIONS", "/$BUCKET/$KEY")
            assertEquals(400, plainOptions.status)
            assertEquals("BadRequest", plainOptions.errorCode())

            val plainOptionsOnMissingBucket = send("OPTIONS", "/cors-missing-bucket")
            assertEquals(400, plainOptionsOnMissingBucket.status)
            assertEquals("BadRequest", plainOptionsOnMissingBucket.errorCode())

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `Actual requests carry the CORS headers of the matching rule`() {
        createClient().use { client ->
            client.createBucket { it.bucket(BUCKET).acl(BucketCannedACL.PUBLIC_READ_WRITE) }
            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(
                        CORSRule.builder()
                            .allowedOrigins("https://app.example.com")
                            .allowedMethods("GET")
                            .exposeHeaders("ETag", "x-amz-meta-shape")
                            .build()
                    )
                }
            }
            putObjectWithContent(client, BUCKET, KEY, "Test")

            val response = send("GET", "/$BUCKET/$KEY", headers = mapOf("Origin" to "https://app.example.com"))
            assertEquals(200, response.status)
            assertEquals("https://app.example.com", response.header("Access-Control-Allow-Origin"))
            assertEquals("true", response.header("Access-Control-Allow-Credentials"))
            assertTrue(response.header("Access-Control-Expose-Headers")!!.contains("ETag"))
            assertTrue(response.header("Access-Control-Expose-Headers")!!.contains("x-amz-meta-shape"))

            val foreignOrigin = send("GET", "/$BUCKET/$KEY", headers = mapOf("Origin" to "https://evil.example"))
            assertEquals(200, foreignOrigin.status)
            assertNull(foreignOrigin.header("Access-Control-Allow-Origin"))

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `Objects read through a presigned link carry the CORS headers of the matching rule`() {
        createClient().use { client ->
            createBucket(client, BUCKET)
            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(
                        CORSRule.builder().allowedOrigins("https://app.example.com").allowedMethods("GET").build()
                    )
                }
            }
            putObjectWithContent(client, BUCKET, KEY, "Test")
            val origin = mapOf("Origin" to "https://app.example.com")

            val presignedPath = getPresigner().use { presigner ->
                presigner.presignGetObject { builder ->
                    builder.getObjectRequest { it.bucket(BUCKET).key(KEY) }.signatureDuration(Duration.ofMinutes(10))
                }.url().toString().removePrefix(ENDPOINT)
            }
            val presigned = send("GET", presignedPath, headers = origin)
            assertEquals(200, presigned.status)
            assertEquals("Test", presigned.body)
            assertEquals("https://app.example.com", presigned.header("Access-Control-Allow-Origin"))

            // without the signature the object stays private, and the browser may still read the refusal
            val unsigned = send("GET", "/$BUCKET/$KEY", headers = origin)
            assertEquals(403, unsigned.status)
            assertEquals("https://app.example.com", unsigned.header("Access-Control-Allow-Origin"))

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `Browser uploads carry the CORS headers of the matching rule`() {
        createClient().use { client ->
            client.createBucket { it.bucket(BUCKET).acl(BucketCannedACL.PUBLIC_READ_WRITE) }
            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(
                        CORSRule.builder()
                            .allowedOrigins("https://app.example.com")
                            .allowedMethods("PUT", "POST")
                            .exposeHeaders("x-amz-meta-shape")
                            .build()
                    )
                }
            }
            val origin = mapOf("Origin" to "https://app.example.com")

            val put = send("PUT", "/$BUCKET/put.txt", headers = origin, body = "Test")
            assertEquals(200, put.status)
            assertEquals("https://app.example.com", put.header("Access-Control-Allow-Origin"))
            assertTrue(put.header("Access-Control-Expose-Headers")!!.contains("ETag"))
            assertTrue(put.header("Access-Control-Expose-Headers")!!.contains("x-amz-meta-shape"))

            val foreignPut = send(
                "PUT",
                "/$BUCKET/foreign.txt",
                headers = mapOf("Origin" to "https://evil.example"),
                body = "Test"
            )
            assertEquals(200, foreignPut.status)
            assertNull(foreignPut.header("Access-Control-Allow-Origin"))

            val boundary = "----CorsFormBoundary"
            val policy = Base64.getEncoder().encodeToString(
                """{"expiration": "${Instant.now().plusSeconds(3600)}", "conditions": [{"bucket": "$BUCKET"}, ["eq", "${'$'}key", "post.txt"]]}"""
                    .toByteArray()
            )
            val mac = Mac.getInstance("HmacSHA1")
            mac.init(SecretKeySpec(SECRET_ACCESS_KEY.toByteArray(), "HmacSHA1"))
            val fields = mapOf(
                "key" to "post.txt",
                "AWSAccessKeyId" to ACCESS_KEY,
                "policy" to policy,
                "signature" to Base64.getEncoder().encodeToString(mac.doFinal(policy.toByteArray()))
            )
            val form = fields.entries.joinToString("") { (name, value) ->
                "--$boundary\r\nContent-Disposition: form-data; name=\"$name\"\r\n\r\n$value\r\n"
            } + "--$boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"post.txt\"\r\n" +
                       "Content-Type: text/plain\r\n\r\nTest\r\n--$boundary--\r\n"
            val post = send(
                "POST",
                "/$BUCKET",
                headers = origin,
                body = form,
                contentType = "multipart/form-data; boundary=$boundary"
            )
            assertEquals(204, post.status)
            assertEquals("https://app.example.com", post.header("Access-Control-Allow-Origin"))
            assertTrue(post.header("Access-Control-Expose-Headers")!!.contains("ETag"))

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `Error responses still carry the CORS headers of the matching rule`() {
        createClient().use { client ->
            client.createBucket { it.bucket(BUCKET).acl(BucketCannedACL.PUBLIC_READ_WRITE) }
            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(
                        CORSRule.builder().allowedOrigins("https://app.example.com").allowedMethods("GET").build()
                    )
                }
            }

            val missing = send("GET", "/$BUCKET/missing.txt", headers = mapOf("Origin" to "https://app.example.com"))
            assertEquals(404, missing.status)
            assertEquals("NoSuchKey", missing.errorCode())
            assertEquals("https://app.example.com", missing.header("Access-Control-Allow-Origin"))

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `A wildcard rule answers with a wildcard and without credentials`() {
        createClient().use { client ->
            client.createBucket { it.bucket(BUCKET).acl(BucketCannedACL.PUBLIC_READ_WRITE) }
            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(CORSRule.builder().allowedOrigins("*").allowedMethods("GET").build())
                }
            }
            putObjectWithContent(client, BUCKET, KEY, "Test")

            val response = send("GET", "/$BUCKET/$KEY", headers = mapOf("Origin" to "https://anywhere.example"))
            assertEquals(200, response.status)
            assertEquals("*", response.header("Access-Control-Allow-Origin"))
            assertNull(response.header("Access-Control-Allow-Credentials"))

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `An object named like the CORS file cannot touch the CORS configuration`() {
        createClient().use { client ->
            client.createBucket { it.bucket(BUCKET).acl(BucketCannedACL.PUBLIC_READ_WRITE) }
            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(
                        CORSRule.builder().allowedOrigins("https://app.example.com").allowedMethods("GET").build()
                    )
                }
            }

            putObjectWithContent(client, BUCKET, "\$cors.xml", "not a configuration")
            val stored = client.getBucketCors { it.bucket(BUCKET) }
            assertEquals(listOf("https://app.example.com"), stored.corsRules().single().allowedOrigins())

            client.deleteObject { it.bucket(BUCKET).key("\$cors.xml") }
            val afterDelete = client.getBucketCors { it.bucket(BUCKET) }
            assertEquals(listOf("https://app.example.com"), afterDelete.corsRules().single().allowedOrigins())

            cleanupBuckets(client, BUCKET)
        }
    }

    @Test
    fun `CORS configuration is shown on the bucket page`() {
        createClient().use { client ->
            createBucket(client, BUCKET)

            val withoutCors = send("GET", "/ui/$BUCKET")
            assertEquals(200, withoutCors.status)
            assertTrue(withoutCors.body.contains("No CORS configuration is stored for this bucket."))

            client.putBucketCors {
                it.bucket(BUCKET).corsConfiguration { cors ->
                    cors.corsRules(
                        CORSRule.builder()
                            .id("ui-rule")
                            .allowedOrigins("https://app.example.com")
                            .allowedMethods("GET")
                            .allowedHeaders("Content-Type")
                            .exposeHeaders("ETag")
                            .maxAgeSeconds(600)
                            .build()
                    )
                }
            }

            // the UI and its API never answer foreign origins, whatever the bucket's rules say
            val uiWithOrigin = send("GET", "/ui/$BUCKET", headers = mapOf("Origin" to "https://app.example.com"))
            assertEquals(200, uiWithOrigin.status)
            assertNull(uiWithOrigin.header("Access-Control-Allow-Origin"))
            val apiWithOrigin = send("GET", "/.api/buckets", headers = mapOf("Origin" to "https://app.example.com"))
            assertNull(apiWithOrigin.header("Access-Control-Allow-Origin"))

            val page = send("GET", "/ui/$BUCKET")
            assertEquals(200, page.status)
            assertTrue(page.body.contains("ui-rule"))
            assertTrue(page.body.contains("https://app.example.com"))
            assertTrue(page.body.contains("Content-Type"))
            assertTrue(page.body.contains("600 seconds"))

            client.deleteBucketCors { it.bucket(BUCKET) }
            val withoutConfiguration = send("GET", "/ui/$BUCKET")
            assertTrue(withoutConfiguration.body.contains("No CORS configuration is stored for this bucket."))

            cleanupBuckets(client, BUCKET)
        }
    }

    private fun createClient(): S3Client {
        return S3Client.builder()
            .credentialsProvider(
                StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(ACCESS_KEY, SECRET_ACCESS_KEY)
                )
            )
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
            .endpointOverride(URI.create(ENDPOINT))
            .region(Region.EU_CENTRAL_1)
            .build()
    }

    private fun preflight(method: String, origin: String): RawResponse {
        return send(
            "OPTIONS",
            "/$BUCKET",
            headers = mapOf(
                "Origin" to origin,
                "Access-Control-Request-Method" to method
            )
        )
    }

    private fun send(
        method: String,
        path: String,
        headers: Map<String, String> = emptyMap(),
        body: String? = null,
        contentType: String? = null
    ): RawResponse {
        val connection = URI(ENDPOINT + path).toURL().openConnection() as HttpURLConnection
        connection.requestMethod = method
        headers.forEach { (name, value) -> connection.setRequestProperty(name, value) }
        if (contentType != null) {
            connection.setRequestProperty("Content-Type", contentType)
        }
        if (body != null) {
            connection.doOutput = true
            connection.outputStream.use { it.write(body.toByteArray()) }
        }

        val status = connection.responseCode
        val bodyText = (if (status < 400) connection.inputStream else connection.errorStream)
            ?.use { String(it.readAllBytes()) }
            .orEmpty()
        val responseHeaders = mutableMapOf<String, List<String>>()
        connection.headerFields.forEach { (name, values) ->
            if (name != null) {
                responseHeaders[name] = values.orEmpty()
            }
        }
        connection.disconnect()

        return RawResponse(status, responseHeaders, bodyText)
    }

    private fun corsXml(vararg rules: String): String {
        return """<?xml version="1.0" encoding="UTF-8"?>""" +
               """<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">""" +
               rules.joinToString("") +
               "</CORSConfiguration>"
    }

    private fun corsRule(
        origins: List<String>,
        methods: List<String>,
        headers: List<String> = emptyList(),
        exposeHeaders: List<String> = emptyList(),
        maxAgeSeconds: Int? = null
    ): String {
        return buildString {
            append("<CORSRule>")
            origins.forEach { append("<AllowedOrigin>").append(it).append("</AllowedOrigin>") }
            methods.forEach { append("<AllowedMethod>").append(it).append("</AllowedMethod>") }
            headers.forEach { append("<AllowedHeader>").append(it).append("</AllowedHeader>") }
            exposeHeaders.forEach { append("<ExposeHeader>").append(it).append("</ExposeHeader>") }
            if (maxAgeSeconds != null) {
                append("<MaxAgeSeconds>").append(maxAgeSeconds).append("</MaxAgeSeconds>")
            }
            append("</CORSRule>")
        }
    }

    private data class RawResponse(
        val status: Int,
        val headers: Map<String, List<String>>,
        val body: String
    ) {
        fun header(name: String): String? {
            return headers.entries
                .firstOrNull { it.key.equals(name, ignoreCase = true) }
                ?.value
                ?.firstOrNull()
        }

        fun errorCode(): String? {
            return Regex("<Code>([^<]+)</Code>").find(body)?.groupValues?.get(1)
        }
    }

    private companion object {
        const val BUCKET = "cors-test"
        const val KEY = "object.txt"
    }
}
