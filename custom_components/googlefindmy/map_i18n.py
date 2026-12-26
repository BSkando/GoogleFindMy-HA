# custom_components/googlefindmy/map_i18n.py
"""Localization catalog for the self-rendered Leaflet map view.

Home Assistant loads ``translations/*.json`` only for entity, config and
service strings into the frontend. The map is a self-built aiohttp HTML page
(``map_view._generate_map_html``) that never receives those translations, so it
needs its own catalog. This module is that dedicated catalog: it is resolved
server-side from ``hass.config.language`` with an English fallback.

It is deliberately kept **out** of ``strings.json`` / ``translations/`` so it
cannot trip the hassfest schema check (a non-standard top-level section there is
a CI risk). See the plan decision A1.

Leaf module: standard library only, with no imports from ``map_view`` or
``coordinator``, so it can be imported from either without an import cycle.

Catalog invariants (enforced by ``tests/test_map_i18n.py``):
- every locale carries the exact same key set as ``en``;
- every value is a non-empty string;
- ``en`` is complete and is the fallback source.

Attribute-safety note: the copy-tooltip values are injected into single-quoted
HTML attributes in the client JS (mirroring the pre-existing English literals),
so no catalog value may contain a single quote ``'``. Keep translations quote
free; the ``en`` reference values already are. Values are also interpolated into
HTML text nodes, so ``<``, ``>``, ``&`` and ``"`` are out as well; both rules are
pinned by ``tests/test_map_i18n.py``. French and Italian wordings are phrased
around the apostrophe on purpose (``cette integration`` rather than
``l'integration``).
"""

from __future__ import annotations

# Languages that render right-to-left. Only ``he`` (Hebrew) is shipped today.
RTL_LANGUAGES: frozenset[str] = frozenset({"he"})

# Full label catalog: locale code -> {label key -> translated string}.
#
# The 18 inventoried source strings map to 21 catalog keys, because the plural
# string ``Showing N points`` splits into ``showing_points_one`` /
# ``showing_points_other`` and the two dual-value strings (own/crowdsourced,
# copy plus-code/coordinates) carry two keys each. ``{n}`` in the plural forms
# is substituted by ``format_showing`` via ``str.replace`` (never ``.format``),
# so literal braces need no escaping.
#
# ``assets_unavailable_title`` / ``assets_unavailable_body`` belong to the
# vendored-asset failure page (``map_view._html_response``), not to the map
# itself: without them a non-English install would drop to an English page
# exactly when something is already wrong. ``not_found_*`` belongs to the page a
# signed-in user gets instead of a map.
MAP_LABELS: dict[str, dict[str, str]] = {
    "en": {
        "unknown_device": "Unknown Device",
        "location_history": "Location History",
        "start_time": "Start Time",
        "end_time": "End Time",
        "min_accuracy": "Min Accuracy (meters)",
        "apply_filters": "Apply Filters",
        "filters_summary": "Filters",
        "showing_points_one": "Showing {n} point",
        "showing_points_other": "Showing {n} points",
        "time": "Time:",
        "accuracy": "Accuracy:",
        "source": "Source:",
        "own_device": "Own Device",
        "crowdsourced": "Crowdsourced",
        "location": "Location:",
        "coordinates": "Coordinates:",
        "copy_to_clipboard": "Copy to clipboard",
        "copy_plus_code": "Copy Plus Code to clipboard",
        "copy_coordinates": "Copy coordinates to clipboard",
        "assets_unavailable_title": "Map unavailable",
        "assets_unavailable_body": (
            "The map assets shipped with this integration could not be read. "
            "Reinstall the integration and reload Home Assistant."
        ),
        "not_found_title": "Map not found",
        "not_found_body": "This map does not exist, or you do not have access to it.",
    },
    "de": {
        "unknown_device": "Unbekanntes Gerät",
        "location_history": "Standortverlauf",
        "start_time": "Startzeit",
        "end_time": "Endzeit",
        "min_accuracy": "Mindestgenauigkeit (Meter)",
        "apply_filters": "Filter anwenden",
        "filters_summary": "Filter",
        "showing_points_one": "{n} Punkt angezeigt",
        "showing_points_other": "{n} Punkte angezeigt",
        "time": "Zeit:",
        "accuracy": "Genauigkeit:",
        "source": "Quelle:",
        "own_device": "Eigenes Gerät",
        "crowdsourced": "Crowdsourcing-Netzwerk",
        "location": "Ort:",
        "coordinates": "Koordinaten:",
        "copy_to_clipboard": "In die Zwischenablage kopieren",
        "copy_plus_code": "Plus Code in die Zwischenablage kopieren",
        "copy_coordinates": "Koordinaten in die Zwischenablage kopieren",
        "assets_unavailable_title": "Karte nicht verfügbar",
        "assets_unavailable_body": (
            "Die mit dieser Integration ausgelieferten Kartendateien konnten nicht "
            "gelesen werden. Installiere die Integration neu und lade Home Assistant neu."
        ),
        "not_found_title": "Karte nicht gefunden",
        "not_found_body": "Diese Karte gibt es nicht. Vielleicht fehlt dir auch nur der Zugriff darauf.",
    },
    "es": {
        "unknown_device": "Dispositivo desconocido",
        "location_history": "Historial de ubicaciones",  # codespell:ignore historial
        "start_time": "Hora de inicio",
        "end_time": "Hora de fin",
        "min_accuracy": "Precisión mínima (metros)",
        "apply_filters": "Aplicar filtros",
        "filters_summary": "Filtros",
        "showing_points_one": "Mostrando {n} punto",
        "showing_points_other": "Mostrando {n} puntos",
        "time": "Hora:",
        "accuracy": "Precisión:",
        "source": "Fuente:",
        "own_device": "Dispositivo propio",
        "crowdsourced": "Red colaborativa",
        "location": "Ubicación:",
        "coordinates": "Coordenadas:",
        "copy_to_clipboard": "Copiar al portapapeles",
        "copy_plus_code": "Copiar Plus Code al portapapeles",
        "copy_coordinates": "Copiar coordenadas al portapapeles",
        "assets_unavailable_title": "Mapa no disponible",
        "assets_unavailable_body": (
            "No se pudieron leer los archivos del mapa incluidos en esta integración. "
            "Reinstala esta integración y recarga Home Assistant."
        ),
        "not_found_title": "Mapa no encontrado",
        "not_found_body": "Este mapa no existe o no tienes acceso a él.",
    },
    "fr": {
        "unknown_device": "Appareil inconnu",  # codespell:ignore appareil
        "location_history": "Historique de localisation",
        "start_time": "Heure de début",
        "end_time": "Heure de fin",
        "min_accuracy": "Précision min. (mètres)",
        "apply_filters": "Appliquer les filtres",
        "filters_summary": "Filtres",
        "showing_points_one": "{n} point affiché",
        "showing_points_other": "{n} points affichés",
        "time": "Heure :",
        "accuracy": "Précision :",
        "source": "Source :",
        "own_device": "Appareil personnel",  # codespell:ignore appareil
        "crowdsourced": "Réseau participatif",
        "location": "Lieu :",
        "coordinates": "Coordonnées :",
        "copy_to_clipboard": "Copier dans le presse-papiers",
        "copy_plus_code": "Copier le Plus Code dans le presse-papiers",
        "copy_coordinates": "Copier les coordonnées dans le presse-papiers",
        "assets_unavailable_title": "Carte indisponible",
        "assets_unavailable_body": (
            "Impossible de lire les fichiers de carte fournis avec cette intégration. "
            "Réinstallez cette intégration puis rechargez Home Assistant."
        ),
        "not_found_title": "Carte introuvable",
        "not_found_body": "Cette carte est inexistante ou vous ne pouvez pas y accéder.",
    },
    "he": {
        "unknown_device": "מכשיר לא ידוע",
        "location_history": "היסטוריית מיקומים",
        "start_time": "שעת התחלה",
        "end_time": "שעת סיום",
        "min_accuracy": "דיוק מזערי (מטרים)",
        "apply_filters": "החל מסננים",
        "filters_summary": "מסננים",
        "showing_points_one": "מציג {n} נקודה",
        "showing_points_other": "מציג {n} נקודות",
        "time": "זמן:",
        "accuracy": "דיוק:",
        "source": "מקור:",
        "own_device": "מכשיר שלי",
        "crowdsourced": "רשת שיתופית",
        "location": "מיקום:",
        "coordinates": "קואורדינטות:",
        "copy_to_clipboard": "העתק ללוח",
        "copy_plus_code": "העתק Plus Code ללוח",
        "copy_coordinates": "העתק קואורדינטות ללוח",
        "assets_unavailable_title": "המפה אינה זמינה",
        "assets_unavailable_body": (
            "לא ניתן לקרוא את קובצי המפה המצורפים לשילוב הזה. "
            "התקן מחדש את השילוב וטען מחדש את Home Assistant."
        ),
        "not_found_title": "המפה לא נמצאה",
        "not_found_body": "המפה הזו לא קיימת, או שאין לך גישה אליה.",
    },
    "it": {
        "unknown_device": "Dispositivo sconosciuto",
        "location_history": "Cronologia posizioni",
        "start_time": "Ora di inizio",
        "end_time": "Ora di fine",
        "min_accuracy": "Precisione minima (metri)",
        "apply_filters": "Applica filtri",
        "filters_summary": "Filtri",
        "showing_points_one": "{n} punto mostrato",
        "showing_points_other": "{n} punti mostrati",
        "time": "Ora:",
        "accuracy": "Precisione:",
        "source": "Sorgente:",
        "own_device": "Dispositivo proprio",
        "crowdsourced": "Rete condivisa",
        "location": "Posizione:",
        "coordinates": "Coordinate:",
        "copy_to_clipboard": "Copia negli appunti",
        "copy_plus_code": "Copia il Plus Code negli appunti",
        "copy_coordinates": "Copia le coordinate negli appunti",
        "assets_unavailable_title": "Mappa non disponibile",
        "assets_unavailable_body": (
            "I file della mappa forniti con questa integrazione non sono "
            "leggibili. Reinstalla questa integrazione e ricarica Home Assistant."
        ),
        "not_found_title": "Mappa non trovata",
        "not_found_body": "Questa mappa non esiste oppure non puoi visualizzarla.",
    },
    "nl": {
        "unknown_device": "Onbekend apparaat",
        "location_history": "Locatiegeschiedenis",
        "start_time": "Starttijd",
        "end_time": "Eindtijd",
        "min_accuracy": "Min. nauwkeurigheid (meters)",
        "apply_filters": "Filters toepassen",
        "filters_summary": "Filters",
        "showing_points_one": "{n} punt weergegeven",
        "showing_points_other": "{n} punten weergegeven",
        "time": "Tijd:",
        "accuracy": "Nauwkeurigheid:",
        "source": "Bron:",
        "own_device": "Eigen apparaat",
        "crowdsourced": "Crowdsourcingnetwerk",
        "location": "Locatie:",
        "coordinates": "Coördinaten:",
        "copy_to_clipboard": "Naar klembord kopiëren",
        "copy_plus_code": "Plus Code naar klembord kopiëren",
        "copy_coordinates": "Coördinaten naar klembord kopiëren",
        "assets_unavailable_title": "Kaart niet beschikbaar",
        "assets_unavailable_body": (
            "De kaartbestanden die bij deze integratie worden meegeleverd, konden niet "
            "worden gelezen. Installeer deze integratie opnieuw en herlaad Home Assistant."
        ),
        "not_found_title": "Kaart niet gevonden",
        "not_found_body": "Deze kaart bestaat niet of je hebt er geen toegang toe.",
    },
    "pl": {
        "unknown_device": "Nieznane urządzenie",
        "location_history": "Historia lokalizacji",
        "start_time": "Czas rozpoczęcia",
        "end_time": "Czas zakończenia",
        "min_accuracy": "Min. dokładność (metry)",
        "apply_filters": "Zastosuj filtry",
        "filters_summary": "Filtry",
        "showing_points_one": "Pokazano {n} punkt",
        "showing_points_other": "Pokazano {n} punktów",
        "time": "Czas:",
        "accuracy": "Dokładność:",
        "source": "Źródło:",
        "own_device": "Własne urządzenie",
        "crowdsourced": "Sieć crowdsourcingowa",
        "location": "Lokalizacja:",
        "coordinates": "Współrzędne:",
        "copy_to_clipboard": "Kopiuj do schowka",
        "copy_plus_code": "Kopiuj Plus Code do schowka",
        "copy_coordinates": "Kopiuj współrzędne do schowka",
        "assets_unavailable_title": "Mapa niedostępna",
        "assets_unavailable_body": (
            "Nie można odczytać plików mapy dostarczonych z tą integracją. "
            "Zainstaluj ponownie tę integrację i przeładuj Home Assistant."
        ),
        "not_found_title": "Nie znaleziono mapy",
        "not_found_body": "Ta mapa nie istnieje lub nie masz do niej dostępu.",
    },
    "pt-BR": {
        "unknown_device": "Dispositivo desconhecido",
        "location_history": "Histórico de localização",
        "start_time": "Hora de início",
        "end_time": "Hora de término",
        "min_accuracy": "Precisão mínima (metros)",
        "apply_filters": "Aplicar filtros",
        "filters_summary": "Filtros",
        "showing_points_one": "Exibindo {n} ponto",
        "showing_points_other": "Exibindo {n} pontos",
        "time": "Hora:",
        "accuracy": "Precisão:",
        "source": "Fonte:",
        "own_device": "Dispositivo próprio",
        "crowdsourced": "Rede colaborativa",
        "location": "Local:",
        "coordinates": "Coordenadas:",
        "copy_to_clipboard": "Copiar para a área de transferência",
        "copy_plus_code": "Copiar Plus Code para a área de transferência",
        "copy_coordinates": "Copiar coordenadas para a área de transferência",
        "assets_unavailable_title": "Mapa indisponível",
        "assets_unavailable_body": (
            "Não foi possível ler os arquivos do mapa incluídos nesta integração. "
            "Reinstale esta integração e recarregue o Home Assistant."
        ),
        "not_found_title": "Mapa não encontrado",
        "not_found_body": "Este mapa não existe ou você não tem acesso a ele.",
    },
    "pt": {
        "unknown_device": "Dispositivo desconhecido",
        "location_history": "Histórico de localização",
        "start_time": "Hora de início",
        "end_time": "Hora de fim",
        "min_accuracy": "Precisão mínima (metros)",
        "apply_filters": "Aplicar filtros",
        "filters_summary": "Filtros",
        "showing_points_one": "A mostrar {n} ponto",
        "showing_points_other": "A mostrar {n} pontos",
        "time": "Hora:",
        "accuracy": "Precisão:",
        "source": "Fonte:",
        "own_device": "Dispositivo próprio",
        "crowdsourced": "Rede colaborativa",
        "location": "Localização:",
        "coordinates": "Coordenadas:",
        "copy_to_clipboard": "Copiar para a área de transferência",
        "copy_plus_code": "Copiar Plus Code para a área de transferência",
        "copy_coordinates": "Copiar coordenadas para a área de transferência",
        "assets_unavailable_title": "Mapa indisponível",
        "assets_unavailable_body": (
            "Não foi possível ler os ficheiros do mapa incluídos nesta integração. "
            "Reinstale esta integração e recarregue o Home Assistant."
        ),
        "not_found_title": "Mapa não encontrado",
        "not_found_body": "Este mapa não existe ou não tem acesso a ele.",
    },
}


# Labels of the share dialog, which the panel shows (``frontend/``). Same invariants
# as ``MAP_LABELS``. ``{n}``, ``{date}``, ``{when}`` and ``{account}`` are filled in by
# the panel; ``{when}`` is a relative time such as "in 5 days". ``dashboard_hint``
# names the card and the action as Home Assistant does in that language.
SHARE_LABELS: dict[str, dict[str, str]] = {
    "en": {
        "share": "Share",
        "close": "Close",
        "back": "Back",
        "copy": "Copy",
        "copied": "Copied",
        "copy_by_hand": "Copy this address by hand:",
        "signed_in": "For signed-in users",
        "dashboard_link": "Link for a dashboard",
        "dashboard_hint": "For a dashboard card such as Shortcut, with the action Navigate. Opens for signed-in users who may see this device.",
        "public_links": "Public links",
        "no_links": "No public links. The map can only be opened by signing in.",
        "public_hint": "Whoever has the link sees the last 7 days without signing in and can pass the link on.",
        "new_link": "Create public link",
        "name": "Name",
        "valid": "Valid for",
        "until_revoked": "Until I revoke it",
        "create": "Create",
        "created": "Created on {date}",
        "expires": "Expires {when}",
        "revoke": "Revoke",
        "revoke_question": "Revoke? The link stops working at once.",
        "cancel": "Cancel",
        "revoked_unsaved": "Revoked, but not saved yet. After a restart it could work again.",
        "retry": "Try again",
        "all_links": "All public links ({n})",
        "search": "Search",
        "older_here": "Older links may still open this device",
        "show": "Show",
        "older": "Older links, {account}",
        "older_static": "May still work, for all devices of this account, without expiry.",
        "older_expiring": "May still work, for all devices of this account. Each one expires at most two weeks after it was copied.",
        "revoke_all": "Revoke all",
        "revoke_all_question": "Revoke all public links of all accounts, {n} in the list and all older ones? They stop working at once.",
        "unavailable": "The stored public links could not be read. None of them works, and none can be created. The Home Assistant log has details.",
        "not_created": "The link could not be saved and was not created.",
        "failed": "That did not work. Please try again.",
        "list_failed": "The public links could not be loaded, so what is shown here may be out of date. Close this dialog and open it again.",
    },
    # codespell:ignore-begin (the other languages)
    "de": {
        "share": "Teilen",
        "close": "Schließen",
        "back": "Zurück",
        "copy": "Kopieren",
        "copied": "Kopiert",
        "copy_by_hand": "Diese Adresse bitte von Hand kopieren:",
        "signed_in": "Für angemeldete Nutzer",
        "dashboard_link": "Link für ein Dashboard",
        "dashboard_hint": "Für eine Dashboard-Karte wie Verknüpfung, mit der Aktion Navigieren. Öffnet sich für angemeldete Nutzer, die dieses Gerät sehen dürfen.",
        "public_links": "Öffentliche Links",
        "no_links": "Keine öffentlichen Links. Die Karte lässt sich nur mit Anmeldung öffnen.",
        "public_hint": "Wer den Link hat, sieht ohne Anmeldung die letzten 7 Tage und kann den Link weitergeben.",
        "new_link": "Öffentlichen Link anlegen",
        "name": "Name",
        "valid": "Gültig",
        "until_revoked": "Bis ich ihn sperre",
        "create": "Anlegen",
        "created": "Angelegt am {date}",
        "expires": "Läuft {when} ab",
        "revoke": "Sperren",
        "revoke_question": "Sperren? Der Link funktioniert dann sofort nicht mehr.",
        "cancel": "Abbrechen",
        "revoked_unsaved": "Gesperrt, aber noch nicht gespeichert. Nach einem Neustart könnte er wieder gelten.",
        "retry": "Erneut versuchen",
        "all_links": "Alle öffentlichen Links ({n})",
        "search": "Suchen",
        "older_here": "Ältere Links können dieses Gerät noch öffnen",
        "show": "Ansehen",
        "older": "Ältere Links, {account}",
        "older_static": "Können noch gelten, für alle Geräte dieses Kontos, ohne Ablauf.",
        "older_expiring": "Können noch gelten, für alle Geräte dieses Kontos. Jeder läuft spätestens zwei Wochen nach dem Kopieren ab.",
        "revoke_all": "Alle sperren",
        "revoke_all_question": "Alle öffentlichen Links aller Konten sperren, {n} aus der Liste und alle älteren? Sie funktionieren dann sofort nicht mehr.",
        "unavailable": "Die gespeicherten öffentlichen Links konnten nicht gelesen werden. Keiner davon gilt, und es lassen sich keine anlegen. Einzelheiten stehen im Protokoll von Home Assistant.",
        "not_created": "Der Link konnte nicht gespeichert werden und wurde nicht angelegt.",
        "failed": "Das hat nicht geklappt. Bitte versuche es noch einmal.",
        "list_failed": "Die öffentlichen Links konnten nicht geladen werden, die Anzeige kann veraltet sein. Schließe diesen Dialog und öffne ihn wieder.",
    },
    "es": {
        "share": "Compartir",
        "close": "Cerrar",
        "back": "Volver",
        "copy": "Copiar",
        "copied": "Copiado",
        "copy_by_hand": "Copia esta dirección a mano:",
        "signed_in": "Para usuarios con sesión iniciada",
        "dashboard_link": "Enlace para un panel",
        "dashboard_hint": "Para una tarjeta del panel como Acceso directo, con la acción Navegar. Se abre para usuarios con sesión iniciada que pueden ver este dispositivo.",
        "public_links": "Enlaces públicos",
        "no_links": "No hay enlaces públicos. El mapa solo se puede abrir iniciando sesión.",
        "public_hint": "Quien tenga el enlace ve los últimos 7 días sin iniciar sesión y puede pasar el enlace a otros.",
        "new_link": "Crear enlace público",
        "name": "Nombre",
        "valid": "Válido",
        "until_revoked": "Hasta que lo revoque",
        "create": "Crear",
        "created": "Creado el {date}",
        "expires": "Caduca {when}",
        "revoke": "Revocar",
        "revoke_question": "¿Revocar? El enlace deja de funcionar de inmediato.",
        "cancel": "Cancelar",
        "revoked_unsaved": "Revocado, pero aún sin guardar. Tras un reinicio podría volver a funcionar.",
        "retry": "Reintentar",
        "all_links": "Todos los enlaces públicos ({n})",
        "search": "Buscar",
        "older_here": "Puede haber enlaces antiguos que aún abran este dispositivo",
        "show": "Ver",
        "older": "Enlaces antiguos, {account}",
        "older_static": "Pueden seguir funcionando, para todos los dispositivos de esta cuenta, sin caducidad.",
        "older_expiring": "Pueden seguir funcionando, para todos los dispositivos de esta cuenta. Cada uno caduca como máximo dos semanas después de copiarlo.",
        "revoke_all": "Revocar todos",
        "revoke_all_question": "¿Revocar todos los enlaces públicos de todas las cuentas, {n} de la lista y todos los antiguos? Dejan de funcionar de inmediato.",
        "unavailable": "No se pudieron leer los enlaces públicos guardados. Ninguno funciona y no se pueden crear otros. El registro de Home Assistant tiene los detalles.",
        "not_created": "El enlace no se pudo guardar y no se ha creado.",
        "failed": "No ha funcionado. Inténtalo de nuevo.",
        "list_failed": "No se pudieron cargar los enlaces públicos, así que lo que se muestra puede no estar actualizado. Cierra este diálogo y vuelve a abrirlo.",
    },
    "fr": {
        "share": "Partager",
        "close": "Fermer",
        "back": "Retour",
        "copy": "Copier",
        "copied": "Copié",
        "copy_by_hand": "Copiez cette adresse à la main :",
        "signed_in": "Pour les utilisateurs connectés",
        "dashboard_link": "Lien pour un tableau de bord",
        "dashboard_hint": "Pour une carte de tableau de bord comme Raccourci, avec une action Naviguer. Fonctionne pour les utilisateurs connectés autorisés à voir cet appareil.",
        "public_links": "Liens publics",
        "no_links": "Aucun lien public. La carte ne peut être ouverte qu’en se connectant.",
        "public_hint": "Toute personne ayant ce lien voit les 7 derniers jours sans se connecter et peut transmettre le lien.",
        "new_link": "Créer un lien public",
        "name": "Nom",
        "valid": "Valable",
        "until_revoked": "Jusqu’à ce que je le révoque",
        "create": "Créer",
        "created": "Créé le {date}",
        "expires": "Expire {when}",
        "revoke": "Révoquer",
        "revoke_question": "Révoquer ? Le lien cesse aussitôt de fonctionner.",
        "cancel": "Annuler",
        "revoked_unsaved": "Révoqué, mais pas encore enregistré. Après un redémarrage, il pourrait fonctionner de nouveau.",
        "retry": "Réessayer",
        "all_links": "Tous les liens publics ({n})",
        "search": "Rechercher",
        "older_here": "Des liens plus anciens peuvent encore ouvrir cet appareil",
        "show": "Afficher",
        "older": "Liens plus anciens, {account}",
        "older_static": "Peuvent encore fonctionner, pour tous les appareils de ce compte, sans expiration.",
        "older_expiring": "Peuvent encore fonctionner, pour tous les appareils de ce compte. Chacun expire au plus tard deux semaines après avoir été copié.",
        "revoke_all": "Tout révoquer",
        "revoke_all_question": "Révoquer tous les liens publics de tous les comptes, {n} dans la liste et tous les plus anciens ? Ils cessent aussitôt de fonctionner.",
        "unavailable": "Les liens publics enregistrés n’ont pas pu être lus. Aucun ne fonctionne et il est impossible d’en créer. Le journal de Home Assistant donne des détails.",
        "not_created": "Le lien n’a pas pu être enregistré et n’a pas été créé.",
        "failed": "Cela n’a pas fonctionné. Veuillez réessayer.",
        "list_failed": "Les liens publics n’ont pas pu être chargés ; l’affichage n’est peut-être plus à jour. Fermez cette fenêtre et ouvrez-la à nouveau.",
    },
    "he": {
        "share": "שיתוף",
        "close": "סגירה",
        "back": "חזרה",
        "copy": "העתקה",
        "copied": "הועתק",
        "copy_by_hand": "העתיקו את הכתובת הזו ידנית:",
        "signed_in": "למשתמשים מחוברים",
        "dashboard_link": "קישור ללוח מחוונים",
        "dashboard_hint": "לכרטיס בלוח המחוונים כמו קיצור דרך, עם הפעולה נווט. נפתח למשתמשים מחוברים שמורשים לראות את המכשיר הזה.",
        "public_links": "קישורים ציבוריים",
        "no_links": "אין קישורים ציבוריים. ניתן לפתוח את המפה רק לאחר התחברות.",
        "public_hint": "כל מי שמחזיק בקישור רואה את 7 הימים האחרונים ללא התחברות ויכול להעביר את הקישור הלאה.",
        "new_link": "יצירת קישור ציבורי",
        "name": "שם",
        "valid": "תוקף",
        "until_revoked": "עד שאבטל אותו",
        "create": "יצירה",
        "created": "נוצר בתאריך {date}",
        "expires": "פג תוקף {when}",
        "revoke": "ביטול הקישור",
        "revoke_question": "לבטל את הקישור? הוא יפסיק לפעול מיד.",
        "cancel": "חזרה ללא שינוי",
        "revoked_unsaved": "הקישור בוטל, אך הביטול עדיין לא נשמר. לאחר הפעלה מחדש הקישור עלול לפעול שוב.",
        "retry": "ניסיון נוסף",
        "all_links": "כל הקישורים הציבוריים ({n})",
        "search": "חיפוש",
        "older_here": "ייתכן שקישורים ישנים עדיין פותחים את המכשיר הזה",
        "show": "הצגה",
        "older": "קישורים ישנים, {account}",
        "older_static": "ייתכן שהם עדיין פועלים, לכל המכשירים בחשבון הזה, ללא תפוגה.",
        "older_expiring": "ייתכן שהם עדיין פועלים, לכל המכשירים בחשבון הזה. כל קישור פג לכל המאוחר שבועיים לאחר שהועתק.",
        "revoke_all": "ביטול כל הקישורים",
        "revoke_all_question": "לבטל את כל הקישורים הציבוריים בכל החשבונות, {n} מהרשימה וכל הישנים? הם יפסיקו לפעול מיד.",
        "unavailable": "לא ניתן היה לקרוא את הקישורים הציבוריים השמורים. אף אחד מהם אינו פועל, ולא ניתן ליצור חדשים. פרטים נמצאים ביומן של Home Assistant.",
        "not_created": "לא ניתן היה לשמור את הקישור, והוא לא נוצר.",
        "failed": "הפעולה לא הצליחה. נסו שוב.",
        "list_failed": "לא ניתן היה לטעון את הקישורים הציבוריים, וייתכן שהתצוגה אינה מעודכנת. סגרו את החלון ופתחו אותו שוב.",
    },
    "it": {
        "share": "Condividi",
        "close": "Chiudi",
        "back": "Indietro",
        "copy": "Copia",
        "copied": "Copiato",
        "copy_by_hand": "Copia questo indirizzo a mano:",
        "signed_in": "Per utenti che hanno effettuato il login",
        "dashboard_link": "Link per una plancia",
        "dashboard_hint": "Per una scheda della plancia come Combinazione rapida, con azione Vai a. Si apre per utenti che hanno effettuato il login e possono vedere questo dispositivo.",
        "public_links": "Link pubblici",
        "no_links": "Nessun link pubblico. La mappa si apre solo dopo il login.",
        "public_hint": "Chi ha il link vede gli ultimi 7 giorni senza login e può passare il link ad altri.",
        "new_link": "Crea link pubblico",
        "name": "Nome",
        "valid": "Valido",
        "until_revoked": "Finché non lo revoco",
        "create": "Crea",
        "created": "Creato il {date}",
        "expires": "Scade {when}",
        "revoke": "Revoca",
        "revoke_question": "Revocare? Il link smette subito di funzionare.",
        "cancel": "Annulla",
        "revoked_unsaved": "Revocato, ma non ancora salvato. Dopo un riavvio potrebbe funzionare di nuovo.",
        "retry": "Riprova",
        "all_links": "Tutti i link pubblici ({n})",
        "search": "Cerca",
        "older_here": "I link meno recenti potrebbero ancora aprire questo dispositivo",
        "show": "Mostra",
        "older": "Link meno recenti, {account}",
        "older_static": "Potrebbero ancora funzionare, per tutti i dispositivi di questo account, senza scadenza.",
        "older_expiring": "Potrebbero ancora funzionare, per tutti i dispositivi di questo account. Ognuno scade al massimo due settimane dopo essere stato copiato.",
        "revoke_all": "Revoca tutti",
        "revoke_all_question": "Revocare tutti i link pubblici di tutti gli account, {n} in elenco e tutti i meno recenti? Smettono subito di funzionare.",
        "unavailable": "Non è stato possibile leggere i link pubblici salvati. Nessuno funziona e non è possibile crearne altri. I dettagli sono nel registro di Home Assistant.",
        "not_created": "Il link non è stato salvato e non è stato creato.",
        "failed": "Operazione non riuscita. Riprova.",
        "list_failed": "Non è stato possibile caricare i link pubblici, quindi quanto mostrato potrebbe non essere aggiornato. Chiudi questa finestra e riaprila.",
    },
    "nl": {
        "share": "Delen",
        "close": "Sluiten",
        "back": "Terug",
        "copy": "Kopiëren",
        "copied": "Gekopieerd",
        "copy_by_hand": "Kopieer dit adres met de hand:",
        "signed_in": "Voor aangemelde gebruikers",
        "dashboard_link": "Link voor een dashboard",
        "dashboard_hint": "Voor een dashboardkaart zoals Snelkoppeling, met de actie Navigeer. Opent voor aangemelde gebruikers die dit apparaat mogen zien.",
        "public_links": "Openbare links",
        "no_links": "Geen openbare links. De kaart opent alleen na aanmelden.",
        "public_hint": "Wie de link heeft, ziet de laatste 7 dagen zonder aanmelden en kan de link doorgeven.",
        "new_link": "Openbare link maken",
        "name": "Naam",
        "valid": "Geldig",
        "until_revoked": "Tot ik hem intrek",
        "create": "Maken",
        "created": "Gemaakt op {date}",
        "expires": "Verloopt {when}",
        "revoke": "Intrekken",
        "revoke_question": "Intrekken? De link werkt dan meteen niet meer.",
        "cancel": "Annuleren",
        "revoked_unsaved": "Ingetrokken, maar nog niet opgeslagen. Na een herstart kan de link weer werken.",
        "retry": "Opnieuw proberen",
        "all_links": "Alle openbare links ({n})",
        "search": "Zoeken",
        "older_here": "Oudere links kunnen dit apparaat mogelijk nog openen",
        "show": "Bekijken",
        "older": "Oudere links, {account}",
        "older_static": "Werken mogelijk nog, voor alle apparaten van dit account, zonder vervaldatum.",
        "older_expiring": "Werken mogelijk nog, voor alle apparaten van dit account. Elke link verloopt uiterlijk twee weken na het kopiëren.",
        "revoke_all": "Alles intrekken",
        "revoke_all_question": "Alle openbare links van alle accounts intrekken, {n} uit de lijst en alle oudere? Ze werken dan meteen niet meer.",
        "unavailable": "De opgeslagen openbare links konden niet worden gelezen. Geen ervan werkt en er kunnen geen nieuwe worden gemaakt. Details staan in het logboek van Home Assistant.",
        "not_created": "De link kon niet worden opgeslagen en is niet gemaakt.",
        "failed": "Dat is niet gelukt. Probeer het opnieuw.",
        "list_failed": "De openbare links konden niet worden geladen; de weergave kan verouderd zijn. Sluit dit venster en open het opnieuw.",
    },
    "pl": {
        "share": "Udostępnij",
        "close": "Zamknij",
        "back": "Wstecz",
        "copy": "Kopiuj",
        "copied": "Skopiowano",
        "copy_by_hand": "Skopiuj ten adres ręcznie:",
        "signed_in": "Dla zalogowanych użytkowników",
        "dashboard_link": "Link do pulpitu",
        "dashboard_hint": "Do karty pulpitu, na przykład Skrót, z akcją Przejdź. Otwiera się zalogowanym użytkownikom, którzy mogą widzieć to urządzenie.",
        "public_links": "Linki publiczne",
        "no_links": "Brak linków publicznych. Mapę można otworzyć tylko po zalogowaniu.",
        "public_hint": "Każdy, kto ma link, widzi ostatnie 7 dni bez logowania i może przekazać link dalej.",
        "new_link": "Utwórz link publiczny",
        "name": "Nazwa",
        "valid": "Ważny",
        "until_revoked": "Dopóki go nie unieważnię",
        "create": "Utwórz",
        "created": "Utworzono {date}",
        "expires": "Wygasa {when}",
        "revoke": "Unieważnij",
        "revoke_question": "Unieważnić? Link natychmiast przestanie działać.",
        "cancel": "Anuluj",
        "revoked_unsaved": "Unieważniony, ale jeszcze niezapisany. Po ponownym uruchomieniu mógłby znów działać.",
        "retry": "Spróbuj ponownie",
        "all_links": "Wszystkie linki publiczne ({n})",
        "search": "Szukaj",
        "older_here": "Starsze linki mogą nadal otwierać to urządzenie",
        "show": "Pokaż",
        "older": "Starsze linki, {account}",
        "older_static": "Mogą nadal działać, dla wszystkich urządzeń tego konta, bez terminu ważności.",
        "older_expiring": "Mogą nadal działać, dla wszystkich urządzeń tego konta. Każdy wygasa najpóźniej dwa tygodnie po skopiowaniu.",
        "revoke_all": "Unieważnij wszystkie",
        "revoke_all_question": "Unieważnić wszystkie linki publiczne wszystkich kont, liczba na liście: {n}, oraz wszystkie starsze? Natychmiast przestaną działać.",
        "unavailable": "Nie udało się odczytać zapisanych linków publicznych. Żaden z nich nie działa i nie można tworzyć nowych. Szczegóły są w dzienniku Home Assistant.",
        "not_created": "Nie udało się zapisać linku, więc nie został utworzony.",
        "failed": "Nie udało się. Spróbuj ponownie.",
        "list_failed": "Nie udało się wczytać linków publicznych, więc widok może być nieaktualny. Zamknij to okno i otwórz je ponownie.",
    },
    "pt-BR": {
        "share": "Compartilhar",
        "close": "Fechar",
        "back": "Voltar",
        "copy": "Copiar",
        "copied": "Copiado",
        "copy_by_hand": "Copie este endereço manualmente:",
        "signed_in": "Para usuários conectados",
        "dashboard_link": "Link para um painel",
        "dashboard_hint": "Para um cartão do painel como Atalho, com a ação Navegar. Abre para usuários conectados que podem ver este dispositivo.",
        "public_links": "Links públicos",
        "no_links": "Nenhum link público. O mapa só abre com login.",
        "public_hint": "Quem tiver o link vê os últimos 7 dias sem login e pode repassar o link.",
        "new_link": "Criar link público",
        "name": "Nome",
        "valid": "Válido",
        "until_revoked": "Até eu revogar",
        "create": "Criar",
        "created": "Criado em {date}",
        "expires": "Expira {when}",
        "revoke": "Revogar",
        "revoke_question": "Revogar? O link para de funcionar imediatamente.",
        "cancel": "Cancelar",
        "revoked_unsaved": "Revogado, mas ainda não salvo. Após uma reinicialização ele poderia voltar a funcionar.",
        "retry": "Tentar novamente",
        "all_links": "Todos os links públicos ({n})",
        "search": "Pesquisar",
        "older_here": "Links antigos ainda podem abrir este dispositivo",
        "show": "Ver",
        "older": "Links antigos, {account}",
        "older_static": "Ainda podem funcionar, para todos os dispositivos desta conta, sem expiração.",
        "older_expiring": "Ainda podem funcionar, para todos os dispositivos desta conta. Cada um expira no máximo duas semanas após ser copiado.",
        "revoke_all": "Revogar todos",
        "revoke_all_question": "Revogar todos os links públicos de todas as contas, {n} da lista e todos os antigos? Eles param de funcionar imediatamente.",
        "unavailable": "Não foi possível ler os links públicos salvos. Nenhum deles funciona e não é possível criar novos. Os detalhes estão no log do Home Assistant.",
        "not_created": "Não foi possível salvar o link, e ele não foi criado.",
        "failed": "Não funcionou. Tente novamente.",
        "list_failed": "Não foi possível carregar os links públicos, então o que é exibido pode estar desatualizado. Feche esta janela e abra-a novamente.",
    },
    "pt": {
        "share": "Partilhar",
        "close": "Fechar",
        "back": "Voltar",
        "copy": "Copiar",
        "copied": "Copiado",
        "copy_by_hand": "Copie este endereço manualmente:",
        "signed_in": "Para utilizadores com sessão iniciada",
        "dashboard_link": "Hiperligação para um painel",
        "dashboard_hint": "Para um cartão do painel como Atalho, com a ação Navegar. Abre para utilizadores com sessão iniciada que podem ver este dispositivo.",
        "public_links": "Hiperligações públicas",
        "no_links": "Nenhuma hiperligação pública. O mapa só abre com sessão iniciada.",
        "public_hint": "Quem tiver a hiperligação vê os últimos 7 dias sem iniciar sessão e pode passar a hiperligação a outros.",
        "new_link": "Criar hiperligação pública",
        "name": "Nome",
        "valid": "Válida",
        "until_revoked": "Até eu a revogar",
        "create": "Criar",
        "created": "Criada em {date}",
        "expires": "Expira {when}",
        "revoke": "Revogar",
        "revoke_question": "Revogar? A hiperligação deixa de funcionar de imediato.",
        "cancel": "Cancelar",
        "revoked_unsaved": "Revogada, mas ainda não guardada. Após um reinício poderia voltar a funcionar.",
        "retry": "Tentar novamente",
        "all_links": "Todas as hiperligações públicas ({n})",
        "search": "Procurar",
        "older_here": "Hiperligações antigas ainda podem abrir este dispositivo",
        "show": "Ver",
        "older": "Hiperligações antigas, {account}",
        "older_static": "Ainda podem funcionar, para todos os dispositivos desta conta, sem expiração.",
        "older_expiring": "Ainda podem funcionar, para todos os dispositivos desta conta. Cada uma expira no máximo duas semanas depois de ser copiada.",
        "revoke_all": "Revogar todas",
        "revoke_all_question": "Revogar todas as hiperligações públicas de todas as contas, {n} da lista e todas as antigas? Deixam de funcionar de imediato.",
        "unavailable": "Não foi possível ler as hiperligações públicas guardadas. Nenhuma funciona e não é possível criar novas. Os detalhes estão no registo do Home Assistant.",
        "not_created": "Não foi possível guardar a hiperligação, e não foi criada.",
        "failed": "Não funcionou. Tente novamente.",
        "list_failed": "Não foi possível carregar as hiperligações públicas, pelo que a informação apresentada pode estar desatualizada. Feche esta janela e abra-a novamente.",
    },
    # codespell:ignore-end
}


def resolve_locale(language: str | None) -> str:
    """Return the locale of the catalogs for a Home Assistant UI language.

    Case-insensitive, in three stages:

    1. exact code match (``pt-BR`` is preferred over its base ``pt``);
    2. base language without region (``de-DE`` -> ``de``);
    3. English for an unknown or missing language.
    """

    lowered = (language or "").strip().lower()
    for wanted in (lowered, lowered.split("-", 1)[0]):
        for code in MAP_LABELS:
            if code.lower() == wanted:
                return code
    return "en"


def resolve_map_labels(language: str | None) -> dict[str, str]:
    """Return the labels of the map page, always a full set.

    A fresh copy, so callers cannot change the shared catalog.
    """

    return dict(MAP_LABELS[resolve_locale(language)])


def resolve_share_labels(language: str | None) -> dict[str, str]:
    """Return the labels of the share dialog, always a full set."""

    locale = resolve_locale(language)
    return {
        **SHARE_LABELS[locale],
        "unknown_device": MAP_LABELS[locale]["unknown_device"],
    }


def format_showing(labels: dict[str, str], count: int) -> str:
    """Return the localized ``Showing N points`` string for ``count`` points.

    Uses a minimal two-form plural (``n == 1`` -> singular, else plural). This is
    intentionally simple: only one plural string exists in the map (plan A5). For
    languages with richer plural rules (for example Polish) the ``_other`` form is
    used for all non-singular counts, a deliberate, documented simplification.
    """

    key = "showing_points_one" if count == 1 else "showing_points_other"
    template = labels.get(key) or labels["showing_points_other"]
    return template.replace("{n}", str(count))


def is_rtl(language: str | None) -> bool:
    """Return ``True`` if the language renders right-to-left (for example ``he``).

    Case-insensitive, region-tolerant (``he-IL`` -> ``he``).
    """

    if not language:
        return False
    lowered = language.strip().lower()
    if lowered in RTL_LANGUAGES:
        return True
    base = lowered.split("-", 1)[0]
    return base in RTL_LANGUAGES
