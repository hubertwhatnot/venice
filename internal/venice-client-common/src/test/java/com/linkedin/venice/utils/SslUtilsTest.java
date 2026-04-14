package com.linkedin.venice.utils;

import static com.linkedin.venice.CommonConfigKeys.SSL_NEEDS_CLIENT_CERT;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.alpini.base.ssl.SslFactory;
import com.linkedin.alpini.netty4.ssl.SSLEngineFactoryImpl;
import com.linkedin.venice.security.DefaultSSLFactory;
import com.linkedin.venice.security.SSLConfig;
import com.linkedin.venice.security.SSLFactory;
import java.util.Properties;
import javax.net.ssl.SSLParameters;
import org.apache.log4j.LogManager;
import org.apache.log4j.Logger;
import org.conscrypt.Conscrypt;
import org.testng.annotations.Test;


public class SslUtilsTest {
  private static Logger LOGGER = LogManager.getLogger(SslUtilsTest.class);

  @Test
  public void testIsConscryptAvailable() {
    String osName = System.getProperty("os.name");
    String osArch = System.getProperty("os.arch");
    if (osName.equalsIgnoreCase("MAC OS X") && osArch.equalsIgnoreCase("aarch64")) {
      assertFalse(SslUtils.isConscryptAvailable(), "Conscrypt shouldn't be available for MAC OS X with aarch64");
    }
    if (osName.equalsIgnoreCase("linux") && osArch.contains("64")) {
      assertTrue(SslUtils.isConscryptAvailable(), "Conscrypt shouldn be available for 64-bit Linux");
    }
  }

  @Test
  public void testToAlpiniSSLConfigPropagatesClientCertRequirement() {
    SSLConfig sslConfigNotRequired = new SSLConfig();
    sslConfigNotRequired.setSslEnabled(true);
    sslConfigNotRequired.setSslRequireClientCerts(false);

    SSLEngineFactoryImpl.Config alpiniConfig = SslUtils.toAlpiniSSLConfig(sslConfigNotRequired);
    assertFalse(
        alpiniConfig.doesSslRequireClientCerts(),
        "Alpini config must not require client certs when Venice SSLConfig has doesSslRequireClientCerts()=false");

    SSLConfig sslConfigRequired = new SSLConfig();
    sslConfigRequired.setSslEnabled(true);
    sslConfigRequired.setSslRequireClientCerts(true);

    SSLEngineFactoryImpl.Config alpiniConfigRequired = SslUtils.toAlpiniSSLConfig(sslConfigRequired);
    assertTrue(
        alpiniConfigRequired.doesSslRequireClientCerts(),
        "Alpini config must require client certs when Venice SSLConfig has doesSslRequireClientCerts()=true");
  }

  @Test
  public void testSSLFactoryWithOpensslSupport() {
    SSLFactory sslFactory = SslUtils.getVeniceLocalSslFactory();
    if (SslUtils.isConscryptAvailable()) {
      SSLFactory adaptedSSLFactory = SslUtils.toSSLFactoryWithOpenSSLSupport(sslFactory);
      assertTrue(
          Conscrypt.isConscrypt(adaptedSSLFactory.getSSLContext()),
          "The adapted SSLContext should be backed by openssl");
    } else {
      LOGGER.info("testSSLFactoryWithOpensslSupport will be skipped since 'Conscrypt' is not available");
    }
  }

  @Test
  public void testSslNeedsClientCertPropertyPropagatesFullChain() throws Exception {
    Properties props = SslUtils.getVeniceLocalSslProperties();

    props.setProperty(SSL_NEEDS_CLIENT_CERT, "false");
    SSLFactory veniceFactory = new DefaultSSLFactory(props);
    SslFactory alpiniFactory = SslUtils.toAlpiniSSLFactory(veniceFactory);
    SSLParameters paramsWant = alpiniFactory.getSSLParameters();
    assertFalse(paramsWant.getNeedClientAuth(), "NEED_CLIENT_AUTH must be false when ssl.needs.client.cert=false");
    assertTrue(paramsWant.getWantClientAuth(), "WANT_CLIENT_AUTH must be true when ssl.needs.client.cert=false");

    props.setProperty(SSL_NEEDS_CLIENT_CERT, "true");
    SSLFactory veniceFactoryStrict = new DefaultSSLFactory(props);
    SslFactory alpiniFactoryStrict = SslUtils.toAlpiniSSLFactory(veniceFactoryStrict);
    SSLParameters paramsNeed = alpiniFactoryStrict.getSSLParameters();
    assertTrue(paramsNeed.getNeedClientAuth(), "NEED_CLIENT_AUTH must be true when ssl.needs.client.cert=true");
  }
}
