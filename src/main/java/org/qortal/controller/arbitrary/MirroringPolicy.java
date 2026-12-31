package org.qortal.controller.arbitrary;

import org.qortal.arbitrary.misc.Service;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/** Immutable, versioned input to the automatic download decision. Membership stays in the name lists. */
public record MirroringPolicy(Integer version, Long revision, Rule defaults,
                              Map<String, Rule> profiles, Map<String, Rule> names) {
    public MirroringPolicy {
        if (version == null || version != 1 || revision == null || revision < 0 || revision == Long.MAX_VALUE)
            throw new IllegalArgumentException("Expected mirroring version 1 and a valid revision");
        if (defaults == null || defaults.profile != null || profiles == null || names == null)
            throw new IllegalArgumentException("Supply defaults, profiles and names. Only names can select profiles");
        profiles = checkedMap(profiles, null);
        names = checkedMap(names, profiles);
    }

    private static Map<String, Rule> checkedMap(Map<String, Rule> input, Map<String, Rule> profiles) {
        Map<String, Rule> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        input.forEach((key, rule) -> {
            if (key.isBlank() || !key.equals(key.strip()) || rule == null || copy.put(key, rule) != null)
                throw new IllegalArgumentException("Invalid or duplicate mirroring name or profile");
            if (rule.profile != null && (profiles == null || !profiles.containsKey(rule.profile)))
                throw new IllegalArgumentException("Only names can select an existing profile");
        });
        return Collections.unmodifiableMap(copy);
    }

    public Rule effective(String name) {
        Rule local = names.get(name);
        if (local == null)
            return defaults;
        Rule base = local.profile == null ? defaults : profiles.get(local.profile).over(defaults);
        return local.over(base);
    }

    public record Rule(String profile, Boolean enabled, Long sizeUnderBytes, List<String> services,
                       List<String> excludeServices, String identifierPrefix, Integer maxAgeDays, Long budgetBytes) {
        public static final Rule EMPTY = new Rule(null, null, null, null, null, null, null, null);

        public Rule {
            if (sizeUnderBytes != null && sizeUnderBytes <= 0 || maxAgeDays != null && maxAgeDays <= 0)
                throw new IllegalArgumentException("Mirroring size and age limits must be positive");
            if (budgetBytes != null && budgetBytes < 0)
                throw new IllegalArgumentException("Mirroring budget cannot be negative");
            if (identifierPrefix != null && identifierPrefix.isBlank())
                throw new IllegalArgumentException("Empty identifier prefix");
            services = checkedServices(services);
            excludeServices = checkedServices(excludeServices);
        }

        private static List<String> checkedServices(List<String> values) {
            if (values == null)
                return null;
            if (values.isEmpty() || values.stream().anyMatch(java.util.Objects::isNull))
                throw new IllegalArgumentException("Expected nonempty service names");
            values.forEach(Service::valueOf);
            return List.copyOf(values);
        }

        private Rule over(Rule base) {
            return new Rule(profile, enabled != null ? enabled : base.enabled,
                    sizeUnderBytes != null ? sizeUnderBytes : base.sizeUnderBytes,
                    services != null ? services : base.services,
                    excludeServices != null ? excludeServices : base.excludeServices,
                    identifierPrefix != null ? identifierPrefix : base.identifierPrefix,
                    maxAgeDays != null ? maxAgeDays : base.maxAgeDays,
                    budgetBytes != null ? budgetBytes : base.budgetBytes);
        }

        /** A null reason means this policy imposes no further restriction. */
        public String rejection(Service service, long size, String identifier, long published, long now) {
            if (Boolean.FALSE.equals(enabled))
                return "mirroring paused";
            if (sizeUnderBytes != null && (size <= 0 || size >= sizeUnderBytes))
                return "mirroring size limit";
            if (services != null && (service == null || !services.contains(service.name())))
                return "mirroring service not selected";
            if (excludeServices != null && service != null && excludeServices.contains(service.name()))
                return "mirroring service excluded";
            if (identifierPrefix != null && (identifier == null || !identifier.startsWith(identifierPrefix)))
                return "mirroring identifier mismatch";
            if (maxAgeDays != null && published < now - TimeUnit.DAYS.toMillis(maxAgeDays))
                return "mirroring age limit";
            return null;
        }
    }
}
