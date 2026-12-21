package org.qortal.utils;

import org.qortal.list.ResourceListManager;

import java.util.List;
import java.util.TreeSet;

public class ListUtils {

    /* Blocking */

    public static List<String> blockedNames() {
        return ResourceListManager.getInstance().getStringsInListsWithPrefix("blockedNames");
    }

    public static boolean isNameBlocked(String name) {
        return ResourceListManager.getInstance().listWithPrefixContains("blockedNames", name, false);
    }

    public static boolean isAddressBlocked(String address) {
        return ResourceListManager.getInstance().listWithPrefixContains("blockedAddresses", address, true);
    }


    /* Mirroring. Legacy list names remain shared with existing clients. */

    public static List<String> mirroredNames() {
        var seen = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
        return followedNames().stream().filter(name -> name != null && !name.isBlank())
                .filter(seen::add).toList();
    }

    public static List<String> followedNames() {
        return ResourceListManager.getInstance().getStringsInListsWithPrefix("followedNames");
    }

    public static boolean isFollowingName(String name) {
        return ResourceListManager.getInstance().listWithPrefixContains("followedNames", name, false);
    }

    public static int followedNamesCount() {
        return ListUtils.followedNames().size();
    }

}
