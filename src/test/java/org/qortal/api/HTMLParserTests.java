package org.qortal.api;

import com.google.common.io.Resources;
import org.eclipse.jetty.server.LocalConnector;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.junit.Before;
import org.junit.Test;
import org.qortal.api.restricted.resource.RenderResource;
import org.qortal.arbitrary.misc.Service;
import org.qortal.test.common.Common;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.junit.Assert.*;

public class HTMLParserTests extends Common {

    private static final String PAGE = "<html><head><title>App</title><script>var own = 1;</script></head><body>INDEX</body></html>";

    /** Values that apps get today, from Hub, gateways and links. */
    private static final String[] USUAL_VALUES = {
            "", "/", "/index.html", "dark", "light", "en", "zh-CN", "default",
            "/user/Some Name/post/123", "/#/search?q=a&b=c", "/a%20b/c+d=e;f,g:h@i!j$k(l)*m~n|o[p]",
            "/it's/a path", "/x > y", "/%%NAME%%",
            "/za\u017c\u00f3\u0142\u0107", "/\u4f60\u597d/\u041f\u0440\u0438\u0432\u0435\u0442", "/\uD83D\uDE80",
    };

    /** Values with characters that mean something to the HTML or script parser. */
    private static final String[] SPECIAL_VALUES = {
            "/a \"quoted\" path/", "/a&amp;b&copy=1/", "/a<b>c", "/</script><i id=\"added\">", "/</SCRIPT ><i id=added>", "/<!--<script>", "/\"><i id=\"added\">",
            "/\";added=1;\"", "/line\nbreak\rand\ttab", "/\u2028and\u2029", "/a\u0000b",
    };

    @Before
    public void beforeTest() throws Exception {
        Common.useDefaultSettings();
    }

    @Test
    public void testAppsGetTheSameValues() {
        for (String value : USUAL_VALUES) {
            checkPage(value);
        }
    }

    @Test
    public void testSpecialCharactersStayInsideTheValue() {
        for (String value : SPECIAL_VALUES) {
            checkPage(value);
        }
    }

    /** Backslashes have always been left out. */
    @Test
    public void testBackslashes() {
        Document document = page("/a\\b\\", "dark\\", "en", "Name", "id\\\"", "/render/APP", true, "render");
        assertEquals("/ab", variable(document, "_qdnPath"));
        assertEquals("dark", variable(document, "_qdnTheme"));
        assertEquals("id\"", variable(document, "_qdnIdentifier"));
    }

    @Test
    public void testLoadingPage() throws Exception {
        Server server = new Server();
        LocalConnector connector = new LocalConnector(server);
        server.addConnector(connector);
        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        context.setContextPath("/");
        context.addServlet(new ServletHolder(new ServletContainer(new ResourceConfig(RenderResource.class))), "/*");
        server.setHandler(context);
        server.start();

        try {
            String template = Resources.toString(Resources.getResource("loading/index.html"), StandardCharsets.UTF_8);
            List<String> elements = tagNames(Jsoup.parse(template));

            for (String value : new String[] {
                    "Some Name", "it's \"quoted\"", "za\u017c\u00f3\u0142\u0107", "back\\slash", "a<b>c",
                    "<!--<script>", "</script><i id=\"added\">", "\";added=1;\"", "line\nbreak",
            }) {
                // A name that nobody has registered, so there is nothing to show yet
                String encoded = URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
                String response = connector.getResponse("GET /render/WEBSITE/" + encoded.replace("%2F", "") + "?theme=" + encoded
                        + "&identifier=" + encoded + " HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                assertTrue(response, response.startsWith("HTTP/1.1 503"));

                // The connector reads every byte as one character
                response = new String(response.getBytes(StandardCharsets.ISO_8859_1), StandardCharsets.UTF_8);
                Document document = Jsoup.parse(response.substring(response.indexOf("\r\n\r\n") + 4));
                assertEquals(value, elements, tagNames(document));
                assertEquals("WEBSITE", variable(document, "service"));
                assertEquals(value.replace("/", ""), variable(document, "name"));
                assertEquals(value, variable(document, "identifier"));
                assertEquals(value, variable(document, "theme"));
            }
        } finally {
            server.stop();
        }
    }

    /** The page asks for the status of the resource, so the name and identifier need to stay inside their part of the address. */
    @Test
    public void testLoadingPageEncodesAddresses() throws Exception {
        String template = Resources.toString(Resources.getResource("loading/index.html"), StandardCharsets.UTF_8);

        int addresses = 0;
        Matcher matcher = Pattern.compile("host \\+ '/arbitrary/.*").matcher(template);
        while (matcher.find()) {
            assertFalse(matcher.group(), Pattern.compile("\\+ (name|identifier)\\b").matcher(matcher.group()).find());
            assertTrue(matcher.group(), matcher.group().contains("+ encodeURIComponent(name)"));
            ++addresses;
        }
        assertEquals(4, addresses);

        // Texts are shown as they are
        assertFalse(Pattern.compile("innerHTML = text").matcher(template).find());
    }

    private static void checkPage(String value) {
        // Like /render, with the default identifier and with another one, and for the developer proxy
        checkPage(value, "Name" + value, "default", "/render/APP", true, "render");
        checkPage(value, "Name" + value, "id" + value, "/render/WEBSITE", true, "render");
        // Like a gateway, where the prefix can contain the identifier, and like a domain map
        checkPage(value, "Name" + value, "id" + value, "/WEBSITE/id" + value, true, "gateway");
        checkPage(value, "Name", "default", "", false, "domainMap");
        checkPage(value, "", null, "", false, "proxy");
    }

    private static void checkPage(String value, String name, String identifier, String prefix, boolean includeNameInPrefix, String context) {
        for (boolean usingCustomRouting : new boolean[] {true, false}) {
            HTMLParser parser = new HTMLParser(name, value, prefix, includeNameInPrefix, PAGE.getBytes(StandardCharsets.UTF_8),
                    context, Service.APP, identifier, value, usingCustomRouting, value);
            parser.addAdditionalHeaderTags();
            Document document = Jsoup.parse(new String(parser.getData(), StandardCharsets.UTF_8));

            // The variables, q-apps.js, on gateways q-apps-gateway.js too, and the page's own script
            assertEquals(value, context.equals("gateway") ? 4 : 3, document.select("script").size());
            assertEquals(value, 1, document.select("base").size());
            assertEquals(value, 0, document.select("#added").size());
            assertEquals(value, "INDEX", document.body().text());

            String base = includeNameInPrefix ? prefix + "/" + name : prefix;
            String folder = value.contains("/") ? value.substring(0, value.lastIndexOf('/')) : "/" + value;
            assertEquals(context, variable(document, "_qdnContext"));
            assertEquals(value, variable(document, "_qdnTheme"));
            assertEquals(value, variable(document, "_qdnLang"));
            assertEquals("APP", variable(document, "_qdnService"));
            assertEquals(name, variable(document, "_qdnName"));
            assertEquals(identifier == null ? "" : identifier, variable(document, "_qdnIdentifier"));
            assertEquals(value, variable(document, "_qdnPath"));
            assertEquals(base, variable(document, "_qdnBase"));
            assertEquals(base + folder, variable(document, "_qdnBaseWithPath"));

            if (value.indexOf('\0') < 0) { // The HTML parser replaces this one
                Element baseElement = document.selectFirst("base");
                assertEquals((usingCustomRouting ? base : base + folder) + "/", baseElement.attr("href"));
            }
        }
    }

    private static Document page(String path, String theme, String lang, String name, String identifier, String prefix,
                                 boolean includeNameInPrefix, String context) {
        HTMLParser parser = new HTMLParser(name, path, prefix, includeNameInPrefix, PAGE.getBytes(StandardCharsets.UTF_8),
                context, Service.APP, identifier, theme, false, lang);
        parser.addAdditionalHeaderTags();
        return Jsoup.parse(new String(parser.getData(), StandardCharsets.UTF_8));
    }

    private static List<String> tagNames(Document document) {
        return document.getAllElements().stream().map(Element::tagName).collect(Collectors.toList());
    }

    /** Reads a variable from the page's scripts, like a browser does. */
    private static String variable(Document document, String name) {
        Pattern pattern = Pattern.compile("var " + name + " ?= ?\"((?:[^\"\\\\\\n\\r]|\\\\.)*)\"");
        for (Element script : document.select("script:not([src])")) {
            Matcher matcher = pattern.matcher(script.data());
            if (matcher.find()) {
                Matcher escape = Pattern.compile("\\\\(?:u([0-9A-Fa-f]{4})|([\"\\\\]))").matcher(matcher.group(1));
                return escape.replaceAll(result -> Matcher.quoteReplacement(result.group(1) != null
                        ? String.valueOf((char) Integer.parseInt(result.group(1), 16)) : result.group(2)));
            }
        }
        return null;
    }

}
