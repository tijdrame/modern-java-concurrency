package com.modernjava.structuredconcurrency;


import com.modernjava.domain.*;
import com.modernjava.service.DeliveryService;
import com.modernjava.service.ProductInfoService;
import com.modernjava.service.ReviewService;

import java.util.concurrent.StructuredTaskScope;


public class ProductServiceStructuredConcurrency {

    private final ProductInfoService productInfoService;
    private final ReviewService reviewService;
    private final DeliveryService deliveryService;

    public ProductServiceStructuredConcurrency(ProductInfoService productInfoService, ReviewService reviewService, DeliveryService deliveryService) {
        this.productInfoService = productInfoService;
        this.reviewService = reviewService;
        this.deliveryService = deliveryService;
    }

    public ProductServiceStructuredConcurrency(ProductInfoService productInfoService, ReviewService reviewService) {
        this.productInfoService = productInfoService;
        this.reviewService = reviewService;
        this.deliveryService = null;
    }


    public Product retrieveProductDetails(String productId) {
        try (var scope =  StructuredTaskScope.open()){
            //fork the tasks
            var productInfoSubtask= scope.fork(()-> productInfoService.retrieveProductInfo(productId));
            var reviewsSubtask = scope.fork(()-> reviewService.retrieveReviews(productId));
            //Join the tasks
            scope.join();
            var productInfo = productInfoSubtask.get();
            var reviews = reviewsSubtask.get();
            return new Product(productId, productInfo, reviews);

        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public ProductV2 retrieveProductDetailsV2(String productId) {
        try {
            ProductInfo productInfo;
            Reviews reviews;

            // Étape 1 : appels parallèles indépendants
            try (var scope = StructuredTaskScope.open()) {
                var productInfoSubtask = scope.fork(() -> productInfoService.retrieveProductInfo(productId));
                var reviewsSubtask = scope.fork(() -> reviewService.retrieveReviews(productId));

                scope.join();

                productInfo = productInfoSubtask.get();
                reviews = reviewsSubtask.get();
            }

            // Étape 2 : dépend de productInfo -> nouveau scope
            DeliveryDetails deliveryDetails;
            try (var deliveryScope = StructuredTaskScope.open()) {
                var deliverySubtask = deliveryScope.fork(() -> deliveryService.retrieveDeliveryInfo(productInfo));

                deliveryScope.join();

                deliveryDetails = deliverySubtask.get();
            }

            return new ProductV2(productId, productInfo, reviews, deliveryDetails);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public ProductV2 retrieveProductDetailsV2Http(String productId) {
        try {
            ProductInfo productInfo;
            Reviews reviews;

            // Étape 1 : appels parallèles indépendants
            try (var scope = StructuredTaskScope.open()) {
                var productInfoSubtask = scope.fork(() -> productInfoService.retrieveProductInfoHttp(productId));
                var reviewsSubtask = scope.fork(() -> reviewService.retrieveReviewsHttp(productId));

                scope.join();

                productInfo = productInfoSubtask.get();
                reviews = reviewsSubtask.get();
            }

            // Étape 2 : dépend de productInfo -> nouveau scope
            DeliveryDetails deliveryDetails;
            try (var deliveryScope = StructuredTaskScope.open()) {
                var deliverySubtask = deliveryScope.fork(() -> deliveryService.retrieveDeliveryInfoHttp(productInfo));

                deliveryScope.join();

                deliveryDetails = deliverySubtask.get();
            }

            return new ProductV2(productId, productInfo, reviews, deliveryDetails);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

}
