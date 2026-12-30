import { useMemo, useState } from 'react';
import { Modal, Pressable, ScrollView, StyleSheet, Text, View } from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';

import { APP_VERSION } from '../app-version';
import {
  LAYOUT_OPTIONS,
  marqueeTarget,
  PALETTE_OPTIONS,
  useDisplayPreferences,
  useTheme,
} from '../theme';
import type {
  Theme,
  ThemePreference,
} from '../theme';

const APPEARANCE_OPTIONS: ReadonlyArray<{ id: ThemePreference; name: string }> = [
  { id: 'system', name: 'Auto' },
  { id: 'light', name: 'Light' },
  { id: 'dark', name: 'Dark' },
];

export function ThemeSwitcher() {
  const [open, setOpen] = useState(false);
  return (
    <>
      <DisplayTrigger onPress={() => setOpen(true)} />
      <DisplaySheet open={open} onClose={() => setOpen(false)} />
    </>
  );
}

export function DisplayTrigger({ compact = false, onPress }: { compact?: boolean; onPress: () => void }) {
  const theme = useTheme();
  const { layout } = useDisplayPreferences();
  const marquee = layout === 'marquee';
  const styles = useMemo(() => makeStyles(theme, marquee), [theme, marquee]);
  return (
    <Pressable
      accessibilityLabel="Display settings"
      accessibilityRole="button"
      onPress={onPress}
      style={({ pressed }) => [
        styles.trigger,
        compact && styles.triggerCompact,
        styles.target,
        pressed && styles.pressed,
      ]}
    >
      <View style={styles.swatch} />
      <Text style={[styles.triggerLabel, compact && styles.triggerLabelCompact]}>Display</Text>
    </Pressable>
  );
}

export function DisplaySheet({ open, onClose }: { open: boolean; onClose: () => void }) {
  const theme = useTheme();
  const {
    preference,
    layout,
    palette,
    setPreference,
    setLayout,
    setPalette,
  } = useDisplayPreferences();
  const marquee = layout === 'marquee';
  const styles = useMemo(() => makeStyles(theme, marquee), [theme, marquee]);

  const subtitle = (
    <Text style={styles.subtitle}>Layout, color scheme, and appearance are independent.</Text>
  );

  return (
    <Modal animationType="fade" onRequestClose={onClose} transparent visible={open}>
      <View style={styles.modal}>
        <Pressable accessibilityLabel="Close display settings" accessibilityRole="button" onPress={onClose} style={StyleSheet.absoluteFill} />
        <SafeAreaView edges={['bottom', 'left', 'right']} style={styles.sheet}>
          <View style={styles.sheetHeader}>
            <View style={marquee && styles.headingText}>
              <Text style={styles.title}>Display</Text>
              {!marquee && subtitle}
            </View>
            <Pressable accessibilityRole="button" onPress={onClose} style={[styles.doneButton, styles.target]}>
              <Text style={styles.done}>Done</Text>
            </Pressable>
          </View>

          <ScrollView contentContainerStyle={styles.sheetContent} showsVerticalScrollIndicator={false} style={styles.sheetScroll}>
            {marquee && subtitle}
            <ChoiceSection title="Layout" hint="Classic is the original native interface.">
              {LAYOUT_OPTIONS.map((option) => (
                <Choice
                  key={option.id}
                  label={option.name}
                  onPress={() => setLayout(option.id)}
                  selected={layout === option.id}
                  styles={styles}
                />
              ))}
            </ChoiceSection>

            <ChoiceSection title="Color scheme" hint="Void, VHS, Panoptic, Redline, Burnt Pumpkin, and Copper are midnight-only.">
              {PALETTE_OPTIONS.map((option) => (
                <Choice
                  key={option.id}
                  label={option.name}
                  onPress={() => setPalette(option.id)}
                  selected={palette === option.id}
                  styles={styles}
                />
              ))}
            </ChoiceSection>

            <ChoiceSection title="Appearance" hint="Auto follows this device and falls back to dark.">
              {APPEARANCE_OPTIONS.map((option) => (
                <Choice
                  key={option.id}
                  label={option.name}
                  onPress={() => setPreference(option.id)}
                  selected={preference === option.id}
                  styles={styles}
                />
              ))}
            </ChoiceSection>

            <View accessibilityLabel={`App version ${APP_VERSION}`} style={styles.appInfo}>
              <Text style={styles.appInfoName}>Noirr Runner</Text>
              <Text style={styles.appInfoVersion}>Version {APP_VERSION}</Text>
            </View>
          </ScrollView>
        </SafeAreaView>
      </View>
    </Modal>
  );
}

function ChoiceSection({
  title,
  hint,
  children,
}: {
  title: string;
  hint: string;
  children: React.ReactNode;
}) {
  const theme = useTheme();
  const styles = useMemo(() => makeStyles(theme), [theme]);
  return (
    <View style={styles.section}>
      <Text style={styles.sectionTitle}>{title}</Text>
      <Text style={styles.hint}>{hint}</Text>
      <View style={styles.choices}>{children}</View>
    </View>
  );
}

function Choice({
  label,
  selected,
  onPress,
  styles,
}: {
  label: string;
  selected: boolean;
  onPress: () => void;
  styles: ReturnType<typeof makeStyles>;
}) {
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityState={{ selected }}
      onPress={onPress}
      style={({ pressed }) => [
        styles.option,
        styles.target,
        selected && styles.optionSelected,
        pressed && styles.pressed,
      ]}
    >
      <Text style={[styles.optionLabel, selected && styles.optionLabelSelected]}>{label}</Text>
    </Pressable>
  );
}

const makeStyles = (theme: Theme, marquee = false) =>
  StyleSheet.create({
    target: marquee ? marqueeTarget : {},
    headingText: { flex: 1 },
    trigger: {
      minHeight: 38,
      paddingHorizontal: 11,
      borderRadius: 10,
      borderWidth: 1,
      borderColor: theme.border,
      backgroundColor: theme.panelAlt,
      flexDirection: 'row',
      alignItems: 'center',
      justifyContent: 'center',
      gap: 6,
    },
    triggerCompact: { minHeight: 34, paddingHorizontal: 8, borderRadius: 9 },
    swatch: { width: 9, height: 9, borderRadius: 5, backgroundColor: theme.accent },
    triggerLabel: { color: theme.text, fontSize: 12, fontWeight: '800' },
    triggerLabelCompact: { fontSize: 10 },
    modal: { flex: 1, justifyContent: 'flex-end', backgroundColor: theme.overlay },
    sheet: {
      maxHeight: '88%',
      padding: 18,
      borderTopLeftRadius: 24,
      borderTopRightRadius: 24,
      borderWidth: 1,
      borderBottomWidth: 0,
      borderColor: theme.border,
      backgroundColor: theme.panel,
      gap: 18,
    },
    sheetHeader: { flexDirection: 'row', justifyContent: 'space-between', alignItems: 'flex-start', gap: 16 },
    sheetScroll: { flexShrink: 1 },
    sheetContent: { gap: 18, paddingBottom: 8 },
    title: { color: theme.text, fontSize: 24, fontWeight: '900' },
    subtitle: { color: theme.textMuted, fontSize: 11, lineHeight: 16, marginTop: 3 },
    doneButton: { minHeight: 38, justifyContent: 'center', paddingHorizontal: 6 },
    done: { color: theme.accent, fontSize: 14, fontWeight: '800' },
    section: { gap: 8 },
    sectionTitle: { color: theme.text, fontSize: 14, fontWeight: '800' },
    hint: { color: theme.textMuted, fontSize: 11, lineHeight: 15 },
    choices: { flexDirection: 'row', flexWrap: 'wrap', gap: 7 },
    option: {
      minHeight: 36,
      paddingHorizontal: 12,
      borderRadius: 18,
      borderWidth: 1,
      borderColor: theme.border,
      backgroundColor: theme.panelAlt,
      alignItems: 'center',
      justifyContent: 'center',
    },
    optionSelected: { borderColor: theme.accent, backgroundColor: theme.accentSoft },
    optionLabel: { color: theme.textMuted, fontSize: 12, fontWeight: '700' },
    optionLabelSelected: { color: theme.accent },
    appInfo: {
      borderTopWidth: StyleSheet.hairlineWidth,
      borderTopColor: theme.border,
      paddingTop: 16,
      gap: 3,
    },
    appInfoName: { color: theme.text, fontSize: 13, fontWeight: '800' },
    appInfoVersion: { color: theme.textMuted, fontSize: 11 },
    pressed: { opacity: 0.68 },
  });
