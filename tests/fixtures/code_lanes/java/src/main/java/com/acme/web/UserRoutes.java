package com.acme.web;

import static org.springframework.web.reactive.function.server.RequestPredicates.*;
import static org.springframework.web.reactive.function.server.RouterFunctions.*;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;

@Configuration
public class UserRoutes {
  @Bean
  RouterFunction<ServerResponse> userRouter(UserHandler h) {
    return nest(path("/v2"), route(GET("/users"), h::list).andRoute(POST("/users"), h::create));
  }
}
