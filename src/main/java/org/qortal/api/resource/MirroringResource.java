package org.qortal.api.resource;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.parameters.RequestBody;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.qortal.api.ApiError;
import org.qortal.api.ApiExceptionFactory;
import org.qortal.api.Security;
import org.qortal.controller.arbitrary.MirroringPolicy;
import org.qortal.list.ResourceListManager;
import org.qortal.naming.Name;
import org.qortal.settings.Settings;
import org.qortal.utils.ListUtils;

import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.*;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ConcurrentModificationException;
import java.util.List;

@Path("/mirroring")
@Tag(name = "Mirroring")
@SecurityRequirement(name = "apiKey")
@Produces(MediaType.APPLICATION_JSON)
public class MirroringResource {
    @Context
    HttpServletRequest request;

    @GET
    @Operation(summary = "Read the current mirroring policy and revision")
    public String policy() {
        Security.checkApiCallAllowed(request);
        try {
            return Settings.getInstance().getMirroringManager().current();
        } catch (IOException e) {
            throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE);
        }
    }

    @POST
    @Consumes(MediaType.APPLICATION_JSON)
    @Operation(summary = "Replace the entire mirroring policy using the revision from GET",
            requestBody = @RequestBody(required = true,
                    content = @Content(schema = @Schema(implementation = MirroringPolicy.class))))
    public String replace(String body) {
        Security.checkApiCallAllowed(request);
        try {
            return Settings.getInstance().getMirroringManager().replace(body);
        } catch (ConcurrentModificationException e) {
            throw new ClientErrorException(Response.Status.CONFLICT);
        } catch (IllegalArgumentException e) {
            throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_CRITERIA);
        } catch (IOException e) {
            throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE);
        }
    }

    @GET
    @Path("/names")
    @Operation(summary = "List names across all mirroring lists, including paused names")
    public List<String> names() {
        Security.checkApiCallAllowed(request);
        return ListUtils.mirroredNames();
    }

    @POST
    @Path("/names")
    @Operation(summary = "Start mirroring a name in the primary list")
    public String add(@QueryParam("name") String name) {
        return membership(name, true);
    }

    @DELETE
    @Path("/names")
    @Operation(summary = "Remove a name from the primary list, preserving its policy and other lists")
    public String remove(@QueryParam("name") String name) {
        return membership(name, false);
    }

    private String membership(String name, boolean include) {
        Security.checkApiCallAllowed(request);
        if (name == null || name.isBlank() || !name.equals(name.strip())
                || name.getBytes(StandardCharsets.UTF_8).length > Name.MAX_NAME_SIZE)
            throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_CRITERIA);
        try {
            ResourceListManager.getInstance().setMirrored(name, include);
            return Boolean.toString(ListUtils.isFollowingName(name));
        } catch (IOException e) {
            throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE);
        }
    }

    @GET
    @Path("/effective/{name}")
    @Operation(summary = "Resolve the mirroring filters for a name independently of membership")
    public String effective(@PathParam("name") String name) {
        Security.checkApiCallAllowed(request);
        try {
            return Settings.getInstance().getMirroringManager().effectiveJson(name);
        } catch (IOException e) {
            throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE);
        }
    }
}
