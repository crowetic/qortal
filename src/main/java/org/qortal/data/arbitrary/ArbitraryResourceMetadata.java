package org.qortal.data.arbitrary;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.swagger.v3.oas.annotations.media.Schema;
import org.qortal.arbitrary.metadata.ArbitraryDataTransactionMetadata;
import org.qortal.arbitrary.misc.Category;

import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlTransient;
import java.util.List;

@XmlAccessorType(XmlAccessType.FIELD)
public class ArbitraryResourceMetadata {

    private String title;
    private String description;
    private List<String> tags;
    private Category category;
    private String categoryName;
    private List<String> files;
    private String mimeType;

    // Only included when updating database
    private ArbitraryResourceData arbitraryResourceData;

    /**
     * Metadata hash the cached row was built from. Internal bookkeeping only: the cache uses it
     * to tell whether a row is current for the latest transaction's metadata file.
     */
    @XmlTransient
    @JsonIgnore
    @Schema(hidden = true)
    private byte[] metadataHash;

    public ArbitraryResourceMetadata() {
    }

    public ArbitraryResourceMetadata(String title, String description, List<String> tags, Category category, List<String> files, String mimeType) {
        this.title = title;
        this.description = description;
        this.tags = tags;
        this.category = category;
        this.files = files;
        this.mimeType = mimeType;

        if (category != null) {
            this.categoryName = category.getName();
        }
    }

    public static ArbitraryResourceMetadata fromTransactionMetadata(ArbitraryDataTransactionMetadata transactionMetadata, boolean includeFileList) {
        if (transactionMetadata == null) {
            return null;
        }
        String title = transactionMetadata.getTitle();
        String description = transactionMetadata.getDescription();
        List<String> tags = transactionMetadata.getTags();
        Category category = transactionMetadata.getCategory();
        String mimeType = transactionMetadata.getMimeType();

        // We don't always want to include the file list as it can be too verbose
        List<String> files = null;
        if (includeFileList) {
            files = transactionMetadata.getFiles();
        }

        // Unlike hasMetadata(), this API-facing helper also considers file lists and MIME type:
        // a resource with only those fields still has metadata to return to clients.
        boolean hasAnyMetadata = (title != null && !title.isEmpty())
                || (description != null && !description.isEmpty())
                || (tags != null && !tags.isEmpty())
                || category != null
                || (files != null && !files.isEmpty())
                || (mimeType != null && !mimeType.isEmpty());
        if (!hasAnyMetadata) {
            return null;
        }

        return new ArbitraryResourceMetadata(title, description, tags, category, files, mimeType);
    }

    public List<String> getFiles() {
        return this.files;
    }

    public void setTitle(String title) {
        this.title = title;
    }

    public String getTitle() {
        return this.title;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public String getDescription() {
        return this.description;
    }

    public void setTags(List<String> tags) {
        this.tags = tags;
    }

    public List<String> getTags() {
        return this.tags;
    }

    public void setCategory(Category category) {
        this.category = category;

        // Also set categoryName
        if (category != null) {
            this.categoryName = category.getName();
        }
    }

    public Category getCategory() {
        return this.category;
    }

    /**
     * Whether this metadata has any field that the metadata cache can store and search.
     * <p>
     * The cache table only holds title, description, category and tags; file lists and MIME type
     * are transaction metadata fields that are never persisted in {@code ArbitraryMetadataCache}.
     */
    public boolean hasMetadata() {
        return (title != null && !title.isEmpty())
                || (description != null && !description.isEmpty())
                || (tags != null && !tags.isEmpty())
                || category != null;
    }

    public void setArbitraryResourceData(ArbitraryResourceData arbitraryResourceData) {
        this.arbitraryResourceData = arbitraryResourceData;
    }
    public ArbitraryResourceData getArbitraryResourceData() {
        return this.arbitraryResourceData;
    }

    public byte[] getMetadataHash() {
        return this.metadataHash;
    }

    public void setMetadataHash(byte[] metadataHash) {
        this.metadataHash = metadataHash;
    }
}
