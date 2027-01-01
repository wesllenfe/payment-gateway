package io.github.wesllenfe.paymentgateway.merchant;

import org.springframework.core.MethodParameter;
import org.springframework.web.bind.support.WebDataBinderFactory;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.method.support.ModelAndViewContainer;

public class AuthenticatedMerchantArgumentResolver implements HandlerMethodArgumentResolver {

    @Override
    public boolean supportsParameter(MethodParameter parameter) {
        return parameter.getParameterType().equals(AuthenticatedMerchant.class);
    }

    @Override
    public AuthenticatedMerchant resolveArgument(MethodParameter parameter, ModelAndViewContainer mavContainer,
                                                 NativeWebRequest webRequest, WebDataBinderFactory binderFactory) {
        Object merchant = webRequest.getAttribute(AuthenticatedMerchant.REQUEST_ATTRIBUTE,
            RequestAttributes.SCOPE_REQUEST);
        if (merchant == null) {
            throw new IllegalStateException("Handler requires an authenticated merchant but none was set");
        }
        return (AuthenticatedMerchant) merchant;
    }
}
