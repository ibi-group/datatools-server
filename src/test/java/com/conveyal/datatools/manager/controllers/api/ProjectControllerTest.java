package com.conveyal.datatools.manager.controllers.api;

import com.conveyal.datatools.DatatoolsTest;
import com.conveyal.datatools.TestUtils;
import com.conveyal.datatools.manager.auth.Auth0Connection;
import com.conveyal.datatools.manager.models.Project;
import com.conveyal.datatools.manager.utils.HttpUtils;
import com.conveyal.datatools.manager.utils.SimpleHttpResponse;
import com.conveyal.datatools.manager.utils.json.JsonUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static com.conveyal.datatools.TestUtils.createFeedSource;
import static com.conveyal.datatools.TestUtils.createProject;
import static org.eclipse.jetty.http.HttpStatus.OK_200;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProjectControllerTest extends DatatoolsTest {
    private static Project project = null;
    private static Project projectTwo = null;

    @BeforeAll
    static void settingUp() throws IOException {
        DatatoolsTest.setUp();
        Auth0Connection.setAuthDisabled(true);

        project = createProject("ProjectOne");
        projectTwo = createProject("ProjectTwo");

        createFeedSource("FeedSourceOne", project);
        createFeedSource("FeedSourceTwo", project);
        createFeedSource("FeedSourceThree", projectTwo);
        createFeedSource("FeedSourceFour", project);
    }

    @AfterAll
    static void tearDown() {
        Auth0Connection.setAuthDisabled(Auth0Connection.getDefaultAuthDisabled());
        if (project != null) {
            project.delete();
        }
        if (projectTwo != null) {
            projectTwo.delete();
        }
    }

    @Test
    void canCountFeedSources() {
        Map<String, Integer> feedSourceCounts = ProjectController.countFeedSourcesByProject();
        // Don't assert size as there can be other projects left out by other tests.
        assertTrue(feedSourceCounts.containsKey(project.id));
        assertTrue(feedSourceCounts.containsKey(projectTwo.id));

        assertEquals(3, feedSourceCounts.get(project.id));
        assertEquals(1, feedSourceCounts.get(projectTwo.id));
    }

    @Test
    void canGetAllProjects() throws IOException {
        SimpleHttpResponse getProjectsResponse = TestUtils.makeRequest("/api/manager/secure/project",
            "",
            HttpUtils.REQUEST_METHOD.GET
        );
        assertEquals(OK_200, getProjectsResponse.status);
        List<Project> projects = JsonUtil.getPOJOFromJSONAsList(
            JsonUtil.getJsonNodeFromResponse(getProjectsResponse),
            Project.class
        );

        // Don't assert size as there can be other projects left out by other tests.

        var projectOneQueried = projects.stream().filter(p -> project.name.equals(p.name)).findFirst();
        assertTrue(projectOneQueried.isPresent());
        assertEquals(3, projectOneQueried.get().projectQueryFeedSourceCount);
        var projectTwoQueried = projects.stream().filter(p -> projectTwo.name.equals(p.name)).findFirst();
        assertTrue(projectTwoQueried.isPresent());
        assertEquals(1, projectTwoQueried.get().projectQueryFeedSourceCount);
    }
}
