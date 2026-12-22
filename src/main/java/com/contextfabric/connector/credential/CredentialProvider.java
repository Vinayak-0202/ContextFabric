package com.contextfabric.connector.credential;

public interface CredentialProvider {
    String resolve(String credentialRef);
}
