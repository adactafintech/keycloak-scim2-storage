package dev.suvera.keycloak.scim2.storage.jpa;

import lombok.Data;
import lombok.ToString;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.NamedQueries;
import jakarta.persistence.NamedQuery;
import java.util.Date;

/**
 * author: suvera
 * date: 10/15/2020 8:08 PM
 */
@NamedQueries({
    @NamedQuery(name="getPendingJobs", query="select u from ScimSyncJobQueue u where u.processed between 0 and 2 order by u.createdOn asc"),
    // A duplicate has the same action for the same user, group and role; a join of another user to the same group is not one.
    @NamedQuery(name="getJobByIdAndAction", query="select u from ScimSyncJobQueue u where u.action = :action"
            + " and (u.userId = :userId or (u.userId is null and :userId is null))"
            + " and (u.groupId = :groupId or (u.groupId is null and :groupId is null))"
            + " and (u.roleId = :roleId or (u.roleId is null and :roleId is null))")
})
@Data
@ToString
@Entity
@Table(name = "SCIM_SYNC_JOB_QUEUE")
public class ScimSyncJobQueue {
    public ScimSyncJobQueue() { }

    public ScimSyncJobQueue(ScimSyncJobQueue other) {
        this.id = other.id;
        this.userId = other.userId;
        this.groupId = other.groupId;
        this.action = other.action;
        this.realmId = other.realmId;
        this.componentId = other.componentId;
        this.processed = other.processed;
        this.createdOn = other.createdOn != null ? new Date(other.createdOn.getTime()) : null;
        this.externalId = other.externalId;
        this.roleId = other.roleId;
        this.roleName = other.roleName;
    }

    @Id
    @Column(name = "ID")
    private String id;

    @Column(name = "USER_ID")
    private String userId;

    @Column(name = "GROUP_ID")
    private String groupId;

    @Column(name = "ROLE_ID")
    private String roleId;

    @Column(name = "ROLE_NAME")
    private String roleName;

    @Column(name = "ACTION", nullable = false)
    private String action;

    @Column(name = "REALM_ID", nullable = false)
    private String realmId;

    @Column(name = "COMPONENT_ID")
    private String componentId;

    @Column(name = "PROCESSED")
    private int processed = 0;

    @Column(name = "CREATED_ON")
    private Date createdOn = new Date();

    @Column(name = "EXTERNAL_ID")
    private String externalId;
}
