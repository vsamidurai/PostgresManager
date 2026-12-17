package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// ObjectIdentity prevents a deleted and recreated resource from being adopted.
type ObjectIdentity struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9-]+$`
	// +kubebuilder:validation:MaxLength=64
	UID string `json:"uid"`
}

// Repository configuration is immutable. Credentials are projected from Secrets;
// changing an encryption key in place does not re-encrypt existing artifacts.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="repository configuration is immutable"
type PostgresBackupRepositorySpec struct {
	// +kubebuilder:default=PgBackRest
	// +kubebuilder:validation:Enum=PgBackRest
	Engine string `json:"engine,omitempty"`
	// +kubebuilder:default=S3
	// +kubebuilder:validation:Enum=S3
	Type string           `json:"type,omitempty"`
	S3   S3RepositorySpec `json:"s3"`
	// EncryptionSecretRef requires a passphrase key of at least 32 bytes.
	EncryptionSecretRef SecretReference `json:"encryptionSecretRef"`
}

// +kubebuilder:validation:XValidation:rule="(self.authentication == 'Secret') == has(self.credentialsSecretRef)",message="Secret authentication requires credentialsSecretRef only"
// +kubebuilder:validation:XValidation:rule="(self.authentication == 'WebIdentity') == has(self.roleARN)",message="WebIdentity authentication requires roleARN only"
type S3RepositorySpec struct {
	// +kubebuilder:validation:Pattern=`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`
	Bucket string `json:"bucket"`
	// +kubebuilder:validation:Pattern=`^[a-z0-9-]{1,63}$`
	Region string `json:"region"`
	// Endpoint is a TLS hostname without a scheme, path or port.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9][a-zA-Z0-9.-]{0,251}[a-zA-Z0-9]$`
	Endpoint string `json:"endpoint"`
	// +kubebuilder:default=443
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`
	// +kubebuilder:default=host
	// +kubebuilder:validation:Enum=host;path
	URIStyle string `json:"uriStyle,omitempty"`
	// Prefix is a base path; repository and database UIDs are appended.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9_-]+(/[a-zA-Z0-9_-]+)*$`
	// +kubebuilder:validation:MaxLength=256
	Prefix string `json:"prefix"`
	// +kubebuilder:validation:Enum=Secret;WebIdentity
	Authentication string `json:"authentication"`
	// Keys: accessKeyID, secretAccessKey, optional sessionToken.
	// +optional
	CredentialsSecretRef *SecretReference `json:"credentialsSecretRef,omitempty"`
	// +kubebuilder:validation:Pattern=`^arn:aws(-us-gov|-cn)?:iam::[0-9]{12}:role/[a-zA-Z0-9+=,.@_/-]+$`
	// +kubebuilder:validation:MaxLength=512
	// +optional
	RoleARN string `json:"roleARN,omitempty"`
	// CASecretRef supplies ca.crt for an S3-compatible TLS endpoint.
	// +optional
	CASecretRef *SecretReference `json:"caSecretRef,omitempty"`
}

type PostgresBackupRepositoryStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=pgrepo
type PostgresBackupRepository struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              PostgresBackupRepositorySpec   `json:"spec"`
	Status            PostgresBackupRepositoryStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type PostgresBackupRepositoryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PostgresBackupRepository `json:"items"`
}

// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="backup requests are immutable"
type PostgresBackupSpec struct {
	ClusterRef    ObjectIdentity `json:"clusterRef"`
	RepositoryRef ObjectIdentity `json:"repositoryRef"`
	// +kubebuilder:default=Full
	// +kubebuilder:validation:Enum=Full
	Type string `json:"type,omitempty"`
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=5
	MaxAttempts int32 `json:"maxAttempts,omitempty"`
	// TimeoutSeconds bounds each attempt, including verification.
	// +kubebuilder:default=900
	// +kubebuilder:validation:Minimum=30
	// +kubebuilder:validation:Maximum=86400
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
}

// BackupArtifact identifies an independently verified, immutable backup set.
// It contains no credentials and survives deletion of the source cluster.
type BackupArtifact struct {
	ID               string      `json:"id"`
	RepositoryUID    string      `json:"repositoryUID"`
	RepositoryHash   string      `json:"repositoryHash"`
	RepositoryPath   string      `json:"repositoryPath"`
	ClusterUID       string      `json:"clusterUID"`
	SystemIdentifier string      `json:"systemIdentifier"`
	PostgresVersion  int32       `json:"postgresVersion"`
	Timeline         int64       `json:"timeline"`
	StartLSN         string      `json:"startLSN"`
	StopLSN          string      `json:"stopLSN"`
	StartWAL         string      `json:"startWAL"`
	StopWAL          string      `json:"stopWAL"`
	StartedAt        metav1.Time `json:"startedAt"`
	CompletedAt      metav1.Time `json:"completedAt"`
	ManifestSHA256   string      `json:"manifestSHA256"`
	VerifiedAt       metav1.Time `json:"verifiedAt"`
}

type PostgresBackupStatus struct {
	ObservedGeneration int64           `json:"observedGeneration,omitempty"`
	Phase              string          `json:"phase,omitempty"`
	Attempts           int32           `json:"attempts,omitempty"`
	AttemptID          string          `json:"attemptID,omitempty"`
	Instance           string          `json:"instance,omitempty"`
	AuthorityTerm      int64           `json:"authorityTerm,omitempty"`
	Deadline           *metav1.Time    `json:"deadline,omitempty"`
	RetryAfter         *metav1.Time    `json:"retryAfter,omitempty"`
	Artifact           *BackupArtifact `json:"artifact,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=pgbackup
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
type PostgresBackup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              PostgresBackupSpec   `json:"spec"`
	Status            PostgresBackupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type PostgresBackupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PostgresBackup `json:"items"`
}

// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="backup configuration must be selected at creation"
type ClusterBackupSpec struct {
	RepositoryRef ObjectIdentity `json:"repositoryRef"`
}

type RestoreSpec struct {
	// +kubebuilder:default=3600
	// +kubebuilder:validation:Minimum=30
	// +kubebuilder:validation:Maximum=86400
	TimeoutSeconds     int32           `json:"timeoutSeconds,omitempty"`
	BackupRef          ObjectIdentity  `json:"backupRef"`
	SuperuserSecretRef SecretReference `json:"superuserSecretRef"`
	// +kubebuilder:default={type:BackupEnd}
	Target RecoveryTarget `json:"target,omitempty"`
}

// RecoveryTarget always names a finite target; no missing WAL can be mistaken
// for an instruction to promote at the currently available end of an archive.
// +kubebuilder:validation:XValidation:rule="(self.type == 'BackupEnd') == (!has(self.value) && !has(self.timeline))",message="Time and LSN require value and explicit timeline; BackupEnd uses verified backup metadata"
// +kubebuilder:validation:XValidation:rule="self.type == 'BackupEnd' || (has(self.value) && has(self.timeline))",message="recovery target requires value and timeline"
type RecoveryTarget struct {
	// +kubebuilder:default=BackupEnd
	// +kubebuilder:validation:Enum=BackupEnd;Time;LSN
	Type string `json:"type,omitempty"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Value string `json:"value,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=4294967295
	// +optional
	Timeline int64 `json:"timeline,omitempty"`
	// +kubebuilder:default=true
	Inclusive *bool `json:"inclusive,omitempty"`
}
