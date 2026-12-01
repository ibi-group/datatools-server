package com.conveyal.datatools.manager.utils;

import com.conveyal.datatools.manager.auth.Auth0UserProfile;
import com.conveyal.datatools.manager.models.Project;
import spark.Request;

import static com.conveyal.datatools.manager.DataManager.publicPath;

/**
 * Helper class for checking project permissions.
 */
public class PermissionsChecker {
    private final Auth0UserProfile userProfile;

    // Check if request was made by a user that is not logged in
    private final boolean publicFilter;

    public PermissionsChecker(Request req) {
        userProfile = req.attribute("user");
        // Check if request was made by a user that is not logged in
        publicFilter = req.pathInfo().matches(publicPath);
    }

    /**
     * Determines whether the user has permissions to take a specific action on a given project.
     */
    public boolean isActionAuthorized(String action, Project project, boolean isAdmin) {
        switch (action) {
            // TODO: limit create action to app/org admins? see code currently in createProject.
            // case "create":
            //     return userProfile.canAdministerOrganization(p.organizationId);
            case "manage":
                return isAdmin;
            case "view":
                // request only authorized if not via public path and user can view
                return !publicFilter && userHasProject(project);
            default:
                return false;
        }
    }

    public boolean userHasProject(Project project) {
        return userProfile.hasProject(project.id, project.organizationId);
    }
}
