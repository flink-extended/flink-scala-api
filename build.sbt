import com.typesafe.tools.mima.core._

Global / onChangedBuildSource := ReloadOnSourceChanges

// sbt 2 hands forked tests a "virtual" classpath that the JVM's own class loader cannot see, which breaks
// Flink's user-code class loader (ClassNotFoundException on Flink classes). Raw puts the classpath back on
// the forked JVM's -cp. Flink's MiniCluster and the type-derivation cache are also not safe to share between
// suites running concurrently in one JVM, so suites run one at a time.
Test / classLoaderLayeringStrategy := ClassLoaderLayeringStrategy.Raw
// sbt 2.0.5 closes test class loaders when the task completes; ScalaTest's reporter then fails to read its
// own resource bundle while printing the run summary.
Global / closeClassLoaders := false
Test / parallelExecution   := false

// sbt 2 itself needs JDK 17+, so CI can no longer check older JDKs simply by running sbt on them.
// When TEST_JAVA_HOME points at another JDK, the forked test JVM uses it instead.
Test / javaHome          := sys.env.get("TEST_JAVA_HOME").filter(_.nonEmpty).map(file)
Global / excludeLintKeys := Set(crossScalaVersions)

lazy val rootScalaVersion = "3.3.8"
lazy val crossVersions    = Seq("2.13.18", rootScalaVersion)
lazy val flinkVersion1    = System.getProperty("flinkVersion1", "1.20.2")
lazy val flinkVersion2    = System.getProperty("flinkVersion2", "2.0.0")

// Version on which the binary compatibility is checked by MiMa
lazy val mimaPreviousVersion = "2.3.1"

ThisBuild / publishTo := localStaging.value

inThisBuild(
  List(
    organization := "com.github.sbt",
    homepage     := Some(url("https://github.com/sbt/sbt-ci-release")),
    developers   := List(
      Developer(
        id = "romangrebennikov",
        name = "Roman Grebennikov",
        email = "grv@dfdx.me",
        url = url("https://dfdx.me/")
      ),
      Developer(
        id = "novakov-alexey",
        name = "Alexey Novakov",
        email = "novakov.alex@gmail.com",
        url = url("https://novakov-alexey.github.io/")
      )
    ),
    scmInfo := Some(
      ScmInfo(
        url("https://github.com/flink-extended/flink-scala-api"),
        "scm:git@github.com:flink-extended/flink-scala-api.git"
      )
    ),
    organization := "org.flinkextended",
    description  := "Community-maintained fork of official Apache Flink Scala API",
    licenses     := Seq(License.Apache2),
    homepage     := Some(url("https://github.com/flink-extended/flink-scala-api"))
  )
)

lazy val `flink-scala-api` = (project in file("."))
  .aggregate(
    `flink`.projectRefs ++
      `flink-1-api`.projectRefs ++
      `flink-2-api`.projectRefs ++
      `examples`.projectRefs *
  )
  .settings(commonSettings)
  .settings(
    scalaVersion       := rootScalaVersion,
    crossScalaVersions := crossVersions,
    // Not published, so there is no previous artifact to check the binary compatibility against
    mimaFailOnNoPrevious := false,
    publish / skip       := true
  )

lazy val commonSettings = Seq(
  libraryDependencies ++= {
    if (scalaBinaryVersion.value.startsWith("2")) {
      Seq(
        "com.softwaremill.magnolia1_2" %% "magnolia"      % "1.1.14",
        "org.scala-lang"                % "scala-reflect" % scalaVersion.value % Provided
      )
    } else {
      Seq(
        "com.softwaremill.magnolia1_3" %% "magnolia"        % "1.3.24",
        "org.scala-lang"               %% "scala3-compiler" % scalaVersion.value % Provided
      )
    }
  },
  // some IT tests won't work without running in forked JVM
  Test / fork := true,
  // Need to isolate macro usage to version-specific folders.
  Compile / unmanagedSourceDirectories += {
    val dir   = (Compile / scalaSource).value.getPath
    val major = CrossVersion.partialVersion(scalaVersion.value).map(_._1).getOrElse(sys.error("no Scala version"))
    file(s"$dir-$major")
  },
  scalacOptions ++= Seq(
    // sbt 2 requires JDK 17+, but the published artifacts must stay loadable on Java 11.
    "-release:11",
    "-deprecation",
    "-feature",
    "-language:higherKinds",
    "-language:implicitConversions"
  ), // Need extra leniency on how much we can inline during typeinfo derivation.
  scalacOptions ++= {
    if (scalaVersion.value.startsWith("3")) {
      Seq("-Xmax-inlines", "128")
    } else {
      Nil
    }
  }
)

// Checks that this build doesn't break the binary compatibility of the code compiled against mimaPreviousVersion
lazy val mimaSettings = Seq(
  mimaPreviousArtifacts       := Set(organization.value %% moduleName.value % mimaPreviousVersion),
  mimaReportSignatureProblems := true,
  // To empty after next release
  mimaBinaryIssueFilters ++= Seq(
    // The snapshots nesting other serializers now hold the nested snapshots instead of the nested serializers
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.CollectionSerializerSnapshot.this"
    ),
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.serializer.CollectionSerializerSnapshot.nestedSerializer"
    ),
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.serializer.CollectionSerializerSnapshot.nestedSerializer_="
    ),
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.SortedCollectionSerializerSnapshot.this"
    ),
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot.this"
    ),
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot.apply"
    ),
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot.copy"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot.copy$default$1"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot.copy$default$2"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot._1"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot._2"
    ),
    ProblemFilters.exclude[IncompatibleSignatureProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot.unapply"
    ),
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot.keySerializer"
    ),
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot.keySerializer_="
    ),
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot.valueSerializer"
    ),
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.serializer.MapSerializer#MapSerializerSnapshot.valueSerializer_="
    ),
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.MutableMapSerializerSnapshot.this"
    ),
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.SortedMapSerializerSnapshot.this"
    ),
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.MutableSortedMapSerializerSnapshot.this"
    ),
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.MappedSerializer#MappedSerializerSnapshot.this"
    ),
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.serializer.MappedSerializer#MappedSerializerSnapshot.ser"
    ),
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.serializer.MappedSerializer#MappedSerializerSnapshot.ser_="
    ),
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.ReverseOrderingSerializerSnapshot.this"
    ),
    ProblemFilters.exclude[IncompatibleMethTypeProblem](
      "org.apache.flinkx.api.serializer.OptionOrderingSerializerSnapshot.this"
    ),
    // The key of the derivation cache is now the class of the type as well, not only its name
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.package#DerivationCacheKey.this(java.lang.String,scala.collection.immutable.Seq)Unit"
    ),
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.package#DerivationCacheKey.apply(java.lang.String,scala.collection.immutable.Seq)org.apache.flinkx.api.package#DerivationCacheKey"
    ),
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.package#DerivationCacheKey.copy(java.lang.String,scala.collection.immutable.Seq)org.apache.flinkx.api.package#DerivationCacheKey"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.package#DerivationCacheKey.copy$default$1()java.lang.String"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.package#DerivationCacheKey.copy$default$2()scala.collection.immutable.Seq"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.package#DerivationCacheKey._1()java.lang.String"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.package#DerivationCacheKey._2()scala.collection.immutable.Seq"
    ),
    ProblemFilters.exclude[IncompatibleSignatureProblem](
      "org.apache.flinkx.api.package#DerivationCacheKey.unapply(org.apache.flinkx.api.package#DerivationCacheKey)scala.Option"
    ),
    ProblemFilters.exclude[MissingTypesProblem]("org.apache.flinkx.api.package$DerivationCacheKey$"),
    // The derivation cache keeps its entries only while their type information is in use
    ProblemFilters.exclude[DirectMissingMethodProblem](
      "org.apache.flinkx.api.TypeInformationDerivation.cache()scala.collection.concurrent.TrieMap"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.auto.cache()scala.collection.concurrent.TrieMap"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.semiauto.cache()scala.collection.concurrent.TrieMap"
    ),
    ProblemFilters.exclude[IncompatibleResultTypeProblem](
      "org.apache.flinkx.api.serializers.cache()scala.collection.concurrent.TrieMap"
    )
  )
)

def flinkDependencies(flinkVersion: String) =
  Seq(
    "org.apache.flink"  % "flink-streaming-java"        % flinkVersion % Provided,
    "org.apache.flink"  % "flink-table-api-java-bridge" % flinkVersion % Provided,
    "org.apache.flink"  % "flink-test-utils"            % flinkVersion % Test,
    ("org.apache.flink" % "flink-streaming-java"        % flinkVersion % Test).classifier("tests"),
    "org.typelevel"    %% "cats-core"                   % "2.13.0"     % Test,
    "org.scalatest"    %% "scalatest"                   % "3.2.20"     % Test,
    "ch.qos.logback"    % "logback-classic"             % "1.6.8"      % Test
  )

// val has to be named `flink` in order to generate `flink-1-api-common` and `flink-2-api-common` project ids
lazy val `flink` = (projectMatrix in file("modules/flink-common-api"))
  .settings(commonSettings)
  .settings(mimaSettings)
  .customRow(
    scalaVersions = crossVersions,
    axisValues = Seq(FlinkAxis.Flink1Common, VirtualAxis.jvm),
    settings = Seq(
      name := "flink-scala-api-common-1",
      libraryDependencies ++= flinkDependencies(flinkVersion1)
    )
  )
  .customRow(
    scalaVersions = crossVersions,
    axisValues = Seq(FlinkAxis.Flink2Common, VirtualAxis.jvm),
    settings = Seq(
      name := "flink-scala-api-common-2",
      libraryDependencies ++= flinkDependencies(flinkVersion2)
    )
  )

lazy val `flink-1-api` = (projectMatrix in file("modules/flink-1-api"))
  .dependsOn(`flink`)
  .settings(commonSettings)
  .settings(mimaSettings)
  .customRow(
    scalaVersions = crossVersions,
    axisValues = Seq(FlinkAxis.Flink1Api, VirtualAxis.jvm),
    settings = Seq(
      name := "flink-scala-api-1",
      libraryDependencies ++= (flinkDependencies(flinkVersion1) :+
        "org.apache.flink" % "flink-java" % flinkVersion1 % Provided)
    )
  )

lazy val `flink-2-api` = (projectMatrix in file("modules/flink-2-api"))
  .dependsOn(`flink`)
  .settings(commonSettings)
  .settings(mimaSettings)
  .customRow(
    scalaVersions = crossVersions,
    axisValues = Seq(FlinkAxis.Flink2Api, VirtualAxis.jvm),
    settings = Seq(
      name := "flink-scala-api-2",
      libraryDependencies ++= flinkDependencies(flinkVersion2)
    )
  )

lazy val docs = (projectMatrix in file("modules/docs")) // important: it must not be docs/
  .dependsOn(`flink-1-api`)
  .jvmPlatform(crossVersions)
  .settings(
    mdocIn         := new File("api-docs"),
    publish / skip := true,
    // mdoc 2.9.3 dropped the `com.lihaoyi:*` exclusion it used to declare on its `scalameta_2.13`
    // dependency, so `sourcecode_2.13` leaks into the Scala 3 docs graph next to `sourcecode_3` and
    // sbt fails the resolution with conflicting cross-version suffixes. Restore the 2.9.2 graph.
    excludeDependencies ++=
      (CrossVersion.partialVersion(scalaVersion.value) match {
        case Some((3, _)) => Seq(ExclusionRule("com.lihaoyi", "sourcecode_2.13"))
        case _            => Nil
      }),
    libraryDependencies ++= Seq(
      "org.apache.flink" % "flink-streaming-java" % flinkVersion1
    )
  )
  .enablePlugins(MdocPlugin)

val flinkMajorAndMinorVersion =
  flinkVersion1.split("\\.").toList.take(2).mkString(".")

lazy val `examples` = (projectMatrix in file("modules/examples"))
  .dependsOn(`flink-1-api`)
  .jvmPlatform(Seq(rootScalaVersion))
  .settings(
    scalaVersion       := rootScalaVersion,
    crossScalaVersions := Seq(rootScalaVersion),
    Test / fork        := true,
    publish / skip     := true,
    // Not published, so there is no previous artifact to check the binary compatibility against
    mimaFailOnNoPrevious := false,
    libraryDependencies ++= Seq(
      "org.apache.flink" % "flink-runtime-web"         % flinkVersion1 % Provided,
      "org.apache.flink" % "flink-clients"             % flinkVersion1 % Provided,
      "org.apache.flink" % "flink-state-processor-api" % flinkVersion1 % Provided,
      // Kafka Connector version is weird and to be set here manually
      "org.apache.flink"  % "flink-connector-kafka"      % s"3.4.0-1.20" % Provided,
      "org.apache.flink"  % "flink-connector-files"      % flinkVersion1 % Provided,
      "org.apache.flink"  % "flink-table-runtime"        % flinkVersion1 % Provided,
      "org.apache.flink"  % "flink-table-planner-loader" % flinkVersion1 % Provided,
      "io.bullet"        %% "borer-core"                 % "1.19.0"      % Provided,
      "ch.qos.logback"    % "logback-classic"            % "1.4.14"      % Provided,
      "org.apache.flink"  % "flink-test-utils"           % flinkVersion1 % Test,
      ("org.apache.flink" % "flink-streaming-java"       % flinkVersion1 % Test).classifier("tests"),
      "org.typelevel"    %% "cats-core"                  % "2.13.0"      % Test,
      "org.scalatest"    %% "scalatest"                  % "3.2.15"      % Test
    ),
    // Flink dependencies are Provided, so they are absent from the default runtime classpath. Both `run` and `runMain`
    // are rebound to the full classpath, otherwise launching any example fails with a NoClassDefFoundError on a Flink
    // class. Passing `Compile / run / runner` to both means `runMain` also picks up the forking configured below.
    Compile / run := Defaults
      .runTask(
        Compile / fullClasspath,
        Compile / run / mainClass,
        Compile / run / runner
      )
      .evaluated,
    Compile / runMain := Defaults
      .runMainTask(
        Compile / fullClasspath,
        Compile / run / runner
      )
      .evaluated,
    Compile / run / fork := true
  )
  .enablePlugins(ProtobufPlugin)
