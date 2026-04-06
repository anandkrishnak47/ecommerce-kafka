package com.ecommerce.ecommerce_kafka.service;

import com.ecommerce.ecommerce_kafka.model.CustomerProfile;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * Spring Data JPA repository for CustomerProfile.
 * Spring auto-generates all CRUD implementations.
 */
@Repository
public interface CustomerProfileRepository extends JpaRepository<CustomerProfile, String> {

    List<CustomerProfile> findBySegment(String segment);

    List<CustomerProfile> findBySyncStatus(String syncStatus);
}
