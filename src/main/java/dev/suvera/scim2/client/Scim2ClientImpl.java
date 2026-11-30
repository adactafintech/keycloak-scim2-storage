package dev.suvera.scim2.client;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import dev.suvera.scim2.schema.ScimConstant;
import dev.suvera.scim2.schema.data.BaseRecord;
import dev.suvera.scim2.schema.data.ScimResponse;
import dev.suvera.scim2.schema.data.misc.*;
import dev.suvera.scim2.schema.data.resource.ResourceType;
import dev.suvera.scim2.schema.data.schema.Schema;
import dev.suvera.scim2.schema.data.sp.SpConfig;
import dev.suvera.scim2.schema.enums.HttpMethod;
import dev.suvera.scim2.schema.enums.ScimOperation;
import dev.suvera.scim2.schema.ex.ScimException;
import dev.suvera.scim2.schema.ex.ScimRateLimitedException;
import dev.suvera.scim2.schema.util.Scim2Protocol;
import dev.suvera.scim2.schema.util.UrlUtil;
import lombok.Data;
import org.apache.commons.lang3.StringUtils;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.*;

import static dev.suvera.scim2.schema.ScimConstant.*;

/**
 * author: suvera
 * date: 10/17/2020 1:48 PM
 */
@SuppressWarnings({ "unused", "FieldCanBeLocal" })
@Data
public class Scim2ClientImpl implements Scim2Client {
    private final static Logger log = Logger.getLogger(Scim2ClientImpl.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final boolean DEBUG = false;

    // Same Content-Type OkHttp sent for a String body with media type application/scim+json.
    private static final String SCIM_JSON_UTF8 = "application/scim+json; charset=utf-8";

    private String endPoint;
    private ScimHttpTransport transport;
    private Scim2Protocol protocol;
    private String spConfigJson;
    private String resourceTypesJson;
    private String schemasJson;

    protected Scim2ClientImpl(String endPoint, ScimHttpTransport transport) throws ScimException {
        init(endPoint, transport);
    }

    protected Scim2ClientImpl(
            String endPoint,
            ScimHttpTransport transport,
            String spConfigJson,
            String resourceTypesJson,
            String schemasJson) throws ScimException {
        this.spConfigJson = spConfigJson;
        this.resourceTypesJson = resourceTypesJson;
        this.schemasJson = schemasJson;
        init(endPoint, transport);
    }

    private void init(String endPoint, ScimHttpTransport transport) throws ScimException {
        endPoint = StringUtils.stripEnd(endPoint, " /");

        this.endPoint = endPoint;
        this.transport = transport;

        ScimResponse spResponse;
        Map<String, List<String>> headers = new HashMap<>();
        headers.put(ScimConstant.CONTENT_TYPE.toLowerCase(), Collections.singletonList("application/scim+json"));
        try {
            spResponse = ScimResponse.of(doRequest(HttpMethod.GET, PATH_SP, null));
            if (spResponse.getCode() != 200) {
                log.error("Response code for " + PATH_SP + " is not 200, but " + spResponse.getCode());
                throw new ScimException("Response code for " + PATH_SP + " is not 200, but " + spResponse.getCode());
            } else if (spResponse.getBody() == null || spResponse.getBody().isEmpty()) {
                log.error("Response Body for " + PATH_SP + " is empty");
                throw new ScimException("Response Body is empty for " + PATH_SP);
            } else if (!isValidJSONObject(spResponse.getBody())) {
                log.error("Response Body for " + PATH_SP + " is NOT a valid JSON object");
                throw new ScimException("Response Body for " + PATH_SP + " is NOT a valid JSON object");
            }
        } catch (ScimException e) {
            if (spConfigJson != null && !spConfigJson.isEmpty()) {
                log.infof("Could not get response from %s, Using Default Json for ServiceProviderConfig", PATH_SP);
                spResponse = new ScimResponse(200, spConfigJson, headers);
            } else {
                throw e;
            }
        }

        ScimResponse rtResponse;
        try {
            rtResponse = ScimResponse.of(doRequest(HttpMethod.GET, PATH_RESOURCETYPES, null));
            if (rtResponse.getCode() != 200) {
                log.error("Response code for " + PATH_RESOURCETYPES + " is not 200, but " + rtResponse.getCode());
                throw new ScimException(
                        "Response code for " + PATH_RESOURCETYPES + " is not 200, but " + rtResponse.getCode());
            } else if (rtResponse.getBody() == null || rtResponse.getBody().isEmpty()) {
                log.error("Response Body for " + PATH_RESOURCETYPES + " is empty");
                throw new ScimException("Response Body is empty for " + PATH_RESOURCETYPES);
            } else if (!isValidJSONObject(rtResponse.getBody())) {
                log.error("Response Body for " + PATH_RESOURCETYPES + " is NOT a valid JSON object");
                throw new ScimException("Response Body for " + PATH_RESOURCETYPES + " is NOT a valid JSON object");
            }
        } catch (ScimException e) {
            if (resourceTypesJson != null && !resourceTypesJson.isEmpty()) {
                log.infof("Could not get response from %s, Using Default Json for ResourceTypes", PATH_RESOURCETYPES);
                rtResponse = new ScimResponse(200, resourceTypesJson, headers);
            } else {
                throw e;
            }
        }

        ScimResponse schemasResponse;
        try {
            schemasResponse = ScimResponse.of(doRequest(HttpMethod.GET, PATH_SCHEMAS, null));
            if (schemasResponse.getCode() != 200) {
                log.error("Response code for " + PATH_SCHEMAS + " is not 200, but " + schemasResponse.getCode());
                throw new ScimException(
                        "Response code for " + PATH_SCHEMAS + " is not 200, but " + schemasResponse.getCode());
            } else if (schemasResponse.getBody() == null || schemasResponse.getBody().isEmpty()) {
                log.error("Response Body for " + PATH_SCHEMAS + " is empty");
                throw new ScimException("Response Body is empty for " + PATH_SCHEMAS);
            } else if (!isValidJSONObject(rtResponse.getBody())) {
                log.error("Response Body for " + PATH_SCHEMAS + " is NOT a valid JSON object");
                throw new ScimException("Response Body for " + PATH_SCHEMAS + " is NOT a valid JSON object");
            }
        } catch (ScimException e) {
            if (schemasJson != null && !schemasJson.isEmpty()) {
                log.infof("Could not get response from %s, Using Default Json for Schemas", PATH_SCHEMAS);
                schemasResponse = new ScimResponse(200, schemasJson, headers);
            } else {
                throw e;
            }
        }

        log.info("Got SCIM Implementation Details");
        this.protocol = new Scim2Protocol(spResponse, rtResponse, schemasResponse);
    }

    private HttpResponse<String> doRequest(
            HttpMethod method,
            String path,
            Object payload) throws ScimException {
        if (path == null) {
            throw new ScimException("Client Exception, empty Path");
        }

        log.infof("Http %s request %s", method, path);
        path = StringUtils.stripStart(path, " /");
        path = "/" + path;

        if (HttpMethod.GET.equals(method)) {
            String query = UrlUtil.queryString(payload);
            if (query != null) {
                path += "?" + query;
            }
        }

        HttpRequest.Builder builder;
        try {
            builder = HttpRequest.newBuilder(UrlUtil.toUri(endPoint + path));
        } catch (IllegalArgumentException e) {
            throw new ScimException("Invalid SCIM request URL: " + endPoint + path, e);
        }
        builder.header("X-Requested-With", CLIENT_NAME);

        String body = null;
        if (payload != null) {
            if (payload instanceof String) {
                body = payload.toString();
            } else {
                objectMapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
                try {
                    body = objectMapper.writeValueAsString(payload);
                } catch (JsonProcessingException e) {
                    throw new ScimException("Failed whole encoding object to JSON", e);
                }
            }
        }

        if (HttpMethod.DELETE.equals(method)) {
            if (body != null && !body.isEmpty()) {
                builder.header(CONTENT_TYPE, SCIM_JSON_UTF8).method("DELETE", BodyPublishers.ofString(body, StandardCharsets.UTF_8));
            } else {
                builder.header(CONTENT_TYPE, "application/scim+json").DELETE();
            }
        } else if (HttpMethod.PUT.equals(method)) {
            builder.header(CONTENT_TYPE, SCIM_JSON_UTF8).PUT(BodyPublishers.ofString(body == null ? "" : body, StandardCharsets.UTF_8));
        } else if (HttpMethod.PATCH.equals(method)) {
            builder.header(CONTENT_TYPE, SCIM_JSON_UTF8).method("PATCH", BodyPublishers.ofString(body == null ? "" : body, StandardCharsets.UTF_8));
        } else if (!HttpMethod.GET.equals(method)) {
            builder.header(CONTENT_TYPE, SCIM_JSON_UTF8).POST(BodyPublishers.ofString(body == null ? "" : body, StandardCharsets.UTF_8));
        } else {
            builder.GET();
        }

        HttpResponse<String> response;
        try {
            response = transport.send(builder);
        } catch (IOException e) {
            throw new ScimException("Could not send HTTP request to scim2 service", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ScimException("Interrupted while sending HTTP request to scim2 service", e);
        }

        if (ScimHttpTransport.isRateLimited(response)) {
            throw new ScimRateLimitedException(String.format(
                    "The SCIM server still answers %d to %s %s after waiting for its rate limit.",
                    response.statusCode(), method, StringUtils.substringBefore(path, "?")));
        }
        return response;
    }

    @Override
    public <T extends BaseRecord> T create(T record, ResourceType resourceType) throws ScimException {
        ScimResponse response = ScimResponse.of(doRequest(
                HttpMethod.POST,
                resourceType.getEndPoint(),
                record));

        /*
         * protocol.validateResponse(
         * ScimOperation.CREATE,
         * response,
         * resourceType,
         * null
         * );
         */

        // noinspection unchecked
        return (T) mapToObject(response.getBody(), record.getClass());
    }

    private <T extends BaseRecord> T mapToObject(String value, Class<T> cls) throws ScimException {
        try {
            return objectMapper.readValue(value, cls);
        } catch (JsonProcessingException e) {
            throw new ScimException("Could not map json to object " + cls.getName(), e);
        }
    }

    @Override
    public <T extends BaseRecord> T read(
            String id,
            Class<T> cls,
            ResourceType resourceType) throws ScimException {

        String path = resourceType.getEndPoint();
        path = StringUtils.stripEnd(path, " /");
        ScimResponse response = ScimResponse.of(doRequest(
                HttpMethod.GET,
                path + "/" + id,
                null));

        /*
         * protocol.validateResponse(
         * ScimOperation.READ,
         * response,
         * resourceType,
         * null
         * );
         */

        return mapToObject(response.getBody(), cls);
    }

    @Override
    public <T extends BaseRecord> T replace(
            String id,
            T record,
            ResourceType resourceType) throws ScimException {
        String path = resourceType.getEndPoint();
        path = StringUtils.stripEnd(path, " /");
        ScimResponse response = ScimResponse.of(doRequest(
                HttpMethod.PUT,
                path + "/" + id,
                record));

        // protocol.validateResponse(
        // ScimOperation.REPLACE,
        // response,
        // resourceType,
        // null
        // );

        // noinspection unchecked
        return (T) mapToObject(response.getBody(), record.getClass());
    }

    @Override
    public void delete(String id, ResourceType resourceType) throws ScimException {
        String path = resourceType.getEndPoint();
        path = StringUtils.stripEnd(path, " /");
        ScimResponse response = ScimResponse.of(doRequest(
                HttpMethod.DELETE,
                path + "/" + id,
                null));

        /*
         * protocol.validateResponse(
         * ScimOperation.DELETE,
         * response,
         * resourceType,
         * null
         * );
         */
    }

    @Override
    public <T extends BaseRecord> PatchResponse<T> patch(
            String id,
            PatchRequest<T> request,
            ResourceType resourceType) throws ScimException {

        if (!protocol.getSp().getPatch().getSupported()) {
            throw new ScimException("Patch Operation is not supported by Service Provider");
        }

        String path = resourceType.getEndPoint();
        path = StringUtils.stripEnd(path, " /");
        ScimResponse response = ScimResponse.of(doRequest(
                HttpMethod.PATCH,
                path + "/" + id,
                request));

        // protocol.validateResponse(
        // ScimOperation.PATCH,
        // response,
        // resourceType,
        // null
        // );

        // Callers don't check the status: without this a timed out patch would count as done and leave the queue.
        if (response.getCode() >= 500) {
            throw new ScimException(String.format("The SCIM server answered %d to PATCH %s/%s",
                    response.getCode(), path, id));
        }

        PatchResponse<T> patchResponse = new PatchResponse<>(request.getRecordType());

        patchResponse.setStatus(response.getCode());

        if (response.getCode() != HttpURLConnection.HTTP_NO_CONTENT) {
            try {
                patchResponse.setResource(mapToObject(response.getBody(), request.getRecordType()));
            } catch (ScimException e) {
                log.error("Patch request has no Resource received.", e);
            }
        }

        return patchResponse;
    }

    @Override
    public <T extends BaseRecord> ListResponse<T> search(
            SearchRequest request,
            Class<T> cls,
            ResourceType resourceType) throws ScimException {
        String path = resourceType.getEndPoint();
        path = StringUtils.stripEnd(path, " /");

        ScimResponse response = ScimResponse.of(doRequest(
                HttpMethod.POST,
                path + PATH_SEARCH,
                request));

        // protocol.validateResponse(
        // ScimOperation.SEARCH,
        // response,
        // resourceType,
        // cls
        // );

        ListResponse<T> listResponse;
        try {
            JavaType type = objectMapper.getTypeFactory().constructParametricType(ListResponse.class, cls);

            listResponse = objectMapper.readValue(response.getBody(), type);
        } catch (JsonProcessingException e) {
            throw new ScimException("Could not parse search response for " + resourceType.getName(), e);
        }

        return listResponse;
    }

    @Override
    public <T extends BaseRecord> ListResponse<T> filter(
            String property,
            String value,
            Class<T> cls,
            ResourceType resourceType) throws ScimException {
        String path = resourceType.getEndPoint();
        path = StringUtils.stripEnd(path, " /");

        ScimResponse response = ScimResponse.of(doRequest(
                HttpMethod.GET,
                path + "?filter=" + property + "+eq+%22" + value + "%22",
                null));

        /*
         * protocol.validateResponse(
         * ScimOperation.SEARCH,
         * response,
         * resourceType,
         * cls
         * );
         */

        ListResponse<T> listResponse;
        try {
            JavaType type = objectMapper.getTypeFactory().constructParametricType(ListResponse.class, cls);

            listResponse = objectMapper.readValue(response.getBody(), type);
        } catch (JsonProcessingException e) {
            throw new ScimException("Could not parse search response for " + resourceType.getName(), e);
        }

        return listResponse;
    }

    @Override
    public MixedListResponse search(SearchRequest request) throws ScimException {
        ScimResponse response = ScimResponse.of(doRequest(
                HttpMethod.POST,
                PATH_SEARCH,
                request));

        // protocol.validateResponse(
        // ScimOperation.SEARCH,
        // response,
        // null,
        // null
        // );

        try {
            return objectMapper.readValue(response.getBody(), MixedListResponse.class);
        } catch (JsonProcessingException e) {
            throw new ScimException("Could not map json to object for BulkResponse", e);
        }
    }

    @Override
    public BulkResponse bulk(BulkRequest request) throws ScimException {
        if (!protocol.getSp().getBulk().getSupported()) {
            throw new ScimException("Bulk Operation is not supported by Service Provider");
        }
        ScimResponse response = ScimResponse.of(doRequest(
                HttpMethod.POST,
                PATH_BULK,
                request));

        // protocol.validateResponse(
        // ScimOperation.BULK,
        // response,
        // null,
        // null
        // );

        try {
            return objectMapper.readValue(response.getBody(), BulkResponse.class);
        } catch (JsonProcessingException e) {
            throw new ScimException("Could not map json to object for BulkResponse", e);
        }
    }

    @Override
    public ResourceType getResourceType(String schemaId) {
        return protocol.getResourceType(schemaId);
    }

    @Override
    public Schema getSchema(String schemaId) {
        return protocol.getSchema(schemaId);
    }

    @Override
    public SpConfig getSpConfig() {
        return protocol.getSp();
    }

    @Override
    public Collection<ResourceType> getResourceTypes() {
        return protocol.getResourceTypes().values();
    }

    @Override
    public Collection<Schema> getSchemas() {
        return protocol.getSchemas().values();
    }

    public static boolean isValidJSONObject(final String json) {
        boolean valid = true;
        JsonNode jsonNode = null;
        try {
            objectMapper.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
            objectMapper.enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
            jsonNode = objectMapper.readTree(json);
            if (!jsonNode.isObject()) {
                log.error("Input is not a valid object structure");
                valid = false;
            }
        } catch (JsonProcessingException e) {
            log.error("Json Processing error ", e);
            valid = false;
        } catch (Exception e) {
            log.error("Json unknown processing error ", e);
        }
        return valid;
    }
}
