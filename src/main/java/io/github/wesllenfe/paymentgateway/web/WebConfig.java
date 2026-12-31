package io.github.wesllenfe.paymentgateway.web;

import java.util.List;

import io.github.wesllenfe.paymentgateway.merchant.AuthenticatedMerchantArgumentResolver;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration(proxyBeanMethods = false)
public class WebConfig implements WebMvcConfigurer {

    @Override
    public void addArgumentResolvers(List<HandlerMethodArgumentResolver> resolvers) {
        resolvers.add(new AuthenticatedMerchantArgumentResolver());
    }
}
