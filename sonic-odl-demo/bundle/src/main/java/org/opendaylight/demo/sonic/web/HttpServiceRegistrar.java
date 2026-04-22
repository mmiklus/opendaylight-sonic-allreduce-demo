package org.opendaylight.demo.sonic.web;

import org.osgi.service.http.HttpService;
import org.osgi.service.http.NamespaceException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Blueprint-managed bean that registers the {@link DashboardServlet} with
 * the OSGi {@link HttpService} (provided by pax-web / Jetty in Karaf).
 *
 * <p>Registration context: {@code /sonic-demo}
 * <ul>
 *   <li>{@code http://karaf-host:8181/sonic-demo/}          → dashboard HTML</li>
 *   <li>{@code http://karaf-host:8181/sonic-demo/api/*}     → REST endpoints</li>
 * </ul>
 *
 * <p>Blueprint XML must declare this bean with:
 * <pre>
 *   init-method="register"
 *   destroy-method="unregister"
 * </pre>
 * and inject the {@code httpService} reference (OSGi service reference to
 * {@code org.osgi.service.http.HttpService}).
 */
public class HttpServiceRegistrar {

    private static final Logger LOG = LoggerFactory.getLogger(HttpServiceRegistrar.class);

    /** Context path under which the servlet is mounted in Karaf's Jetty. */
    public static final String CONTEXT_PATH = "/sonic-demo";

    private HttpService      httpService;
    private DashboardServlet servlet;

    /** Injected by Blueprint. */
    public void setHttpService(HttpService httpService) {
        this.httpService = httpService;
    }

    /** Injected by Blueprint. */
    public void setServlet(DashboardServlet servlet) {
        this.servlet = servlet;
    }

    /** Called by Blueprint after all dependencies are resolved (init-method). */
    public void register() {
        try {
            httpService.registerServlet(CONTEXT_PATH, servlet, null, null);
            LOG.info("Dashboard registered at http://<karaf-host>:8181{}/", CONTEXT_PATH);
            LOG.info("API available at http://<karaf-host>:8181{}/api/snapshot", CONTEXT_PATH);
        } catch (NamespaceException e) {
            LOG.warn("Servlet context {} already registered: {}", CONTEXT_PATH, e.getMessage());
        } catch (Exception e) {
            LOG.error("Failed to register dashboard servlet: {}", e.getMessage(), e);
            throw new RuntimeException("Servlet registration failed", e);
        }
    }

    /** Called by Blueprint on bundle stop (destroy-method). */
    public void unregister() {
        try {
            httpService.unregister(CONTEXT_PATH);
            LOG.info("Dashboard unregistered from {}", CONTEXT_PATH);
        } catch (Exception e) {
            LOG.warn("Error unregistering servlet: {}", e.getMessage());
        }
    }
}
