package io.github.wesllenfe.paymentgateway.merchant;

import java.util.UUID;

public record AuthenticatedMerchant(UUID id, String name) {

    public static final String REQUEST_ATTRIBUTE = AuthenticatedMerchant.class.getName();
}
